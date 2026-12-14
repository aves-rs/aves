use tokio::sync::oneshot;
use uuid::Uuid;

use super::actor::{Actor, FetchResult, InFlightPoll};
use super::error::FeedsError;
use super::fetch::{FetchError, FetchOutcome, FetchRequest};
use super::messages::FeedsResponse;
use super::store_feed_state::PollState;
use super::store_feeds::FeedRow;

pub(super) fn next_failure_delay(interval_seconds: u32, failures: u32) -> i64 {
    let factor = 1u64.checked_shl(failures).unwrap_or(u64::MAX);
    i64::try_from(
        u64::from(interval_seconds)
            .saturating_mul(factor)
            .min(86_400),
    )
    .unwrap_or(86_400)
}

impl Actor {
    pub(super) async fn poll_tick(&mut self) {
        if !self.running {
            return;
        }
        let now = (self.clock)();
        let feeds = match self.store().await {
            Ok(store) => store.due_feeds(now).await.map_err(FeedsError::from),
            Err(error) => Err(error),
        };
        match feeds {
            Ok(feeds) => {
                for feed in feeds {
                    match Uuid::parse_str(&feed.id) {
                        Ok(id) if !self.inflight.contains_key(&id) => self.start_poll(id, feed, Vec::new()),
                        Ok(_) => {}
                        Err(error) => tracing::warn!(%error, "Invalid stored feed ID"),
                    }
                }
            }
            Err(error) => tracing::warn!(%error, "Could not load due feeds"),
        }
    }

    pub(super) async fn request_refresh(
        &mut self,
        id: Uuid,
        reply: oneshot::Sender<Result<FeedsResponse, FeedsError>>,
    ) {
        let feed = match self.store().await {
            Ok(store) => store
                .get_feed(&id.to_string())
                .await
                .map_err(FeedsError::from),
            Err(error) => Err(error),
        };
        let feed = match feed {
            Ok(Some(feed)) => feed,
            Ok(None) => {
                let _ = reply.send(Err(FeedsError::NotFound {
                    what: format!("feed {id}"),
                }));
                return;
            }
            Err(error) => {
                let _ = reply.send(Err(error));
                return;
            }
        };
        if !feed.enabled {
            let _ = reply.send(Err(FeedsError::FeedDisabled));
            return;
        }
        let now = (self.clock)();
        if let Some(until) = feed.backoff_until.filter(|until| *until > now) {
            let _ = reply.send(Err(FeedsError::BackoffActive { until }));
            return;
        }
        if !self.running {
            let _ = reply.send(Err(FeedsError::Internal {
                reason: "feeds server stopped".into(),
            }));
            return;
        }
        if let Some(poll) = self.inflight.get_mut(&id) {
            poll.waiters.push(reply);
        } else {
            self.start_poll(id, feed, vec![reply]);
        }
    }

    fn start_poll(
        &mut self,
        id: Uuid,
        feed: FeedRow,
        waiters: Vec<oneshot::Sender<Result<FeedsResponse, FeedsError>>>,
    ) {
        let generation = feed.generation;
        let epoch = self.epoch;
        self.inflight.insert(
            id,
            InFlightPoll {
                generation,
                epoch,
                waiters,
            },
        );
        let tx = self.fetch_tx.clone();
        let fetcher = self.fetcher.clone();
        let slots = self.fetch_slots.clone();
        let clock = self.clock.clone();
        let mut cancel = self.feed_cancellation(id);
        self.tasks.spawn(async move {
            let outcome = match url::Url::parse(&feed.url) {
                Ok(url) => match tokio::select! {
                    biased;
                    _ = cancel.changed() => return,
                    permit = slots.acquire_owned() => permit,
                } {
                    Ok(_permit) => {
                        if *cancel.borrow() {
                            return;
                        }
                        fetcher
                            .fetch(FetchRequest {
                                url,
                                etag: feed.etag,
                                last_modified: feed.last_modified,
                            })
                            .await
                    }
                    Err(_) => Err(FetchError::Transport("fetch concurrency limit closed".into())),
                },
                Err(_) => Err(FetchError::InvalidUrl),
            };
            let _ = tx
                .send(FetchResult {
                    feed_id: id,
                    generation,
                    epoch,
                    outcome,
                    fetched_at: clock(),
                })
                .await;
        });
    }

    pub(super) async fn handle_fetch_result(&mut self, result: FetchResult) {
        let matches = self
            .inflight
            .get(&result.feed_id)
            .is_some_and(|poll| poll.generation == result.generation && poll.epoch == result.epoch);
        if !matches {
            tracing::warn!(feed_id = %result.feed_id, "Dropping unmatched Feeds fetch result");
            return;
        }
        let poll = self
            .inflight
            .remove(&result.feed_id)
            .expect("matched in-flight poll");
        let outcome = self.process_fetch_result(result).await;
        for waiter in poll.waiters {
            let _ = waiter.send(outcome.clone());
        }
    }

    async fn process_fetch_result(&mut self, result: FetchResult) -> Result<FeedsResponse, FeedsError> {
        let stale = || FeedsError::Internal {
            reason: "feed changed during polling".into(),
        };
        if !self.running || self.epoch != result.epoch {
            tracing::warn!(feed_id = %result.feed_id, "Dropping stale Feeds fetch result");
            return Err(stale());
        }
        let feed = self
            .store()
            .await?
            .get_feed(&result.feed_id.to_string())
            .await?;
        let feed = match feed {
            Some(feed) if feed.enabled && feed.generation == result.generation => feed,
            _ => {
                tracing::warn!(feed_id = %result.feed_id, "Dropping result for changed or disabled feed");
                return Err(stale());
            }
        };
        let now = (self.clock)();
        let mut state = PollState {
            next_poll_at: now.saturating_add(feed.interval_seconds),
            consecutive_failures: 0,
            backoff_until: None,
            last_outcome: Some("success".into()),
            etag: feed.etag.clone(),
            last_modified: feed.last_modified.clone(),
            mark_initialized: false,
        };
        let mut server_delay = None;
        let outcome = match result.outcome {
            Ok(FetchOutcome::Fetched {
                body,
                etag,
                last_modified,
                final_url,
            }) => {
                let committed = self
                    .commit_fetched(
                        &feed,
                        result.epoch,
                        &final_url,
                        body,
                        (etag.clone(), last_modified.clone()),
                        result.fetched_at,
                    )
                    .await;
                if committed.is_ok() {
                    state.etag = etag;
                    state.last_modified = last_modified;
                    state.mark_initialized = !feed.initialized;
                }
                committed
            }
            Ok(FetchOutcome::NotModified) => Ok(()),
            Ok(FetchOutcome::ServerBackoff {
                retry_after_seconds,
                status,
            }) => {
                server_delay = Some(i64::try_from(retry_after_seconds).unwrap_or(i64::MAX));
                Err(FeedsError::Fetch {
                    reason: format!("server returned status {status}"),
                })
            }
            Err(error) => Err(FeedsError::Fetch {
                reason: error.to_string(),
            }),
        };
        if outcome.is_err() {
            state.consecutive_failures = feed.consecutive_failures.saturating_add(1);
            let interval = u32::try_from(feed.interval_seconds).unwrap_or(u32::MAX);
            let failures = u32::try_from(state.consecutive_failures).unwrap_or(u32::MAX);
            let local = next_failure_delay(interval, failures);
            let delay = server_delay.unwrap_or(0).max(local);
            let until = now.saturating_add(delay);
            state.next_poll_at = until;
            state.backoff_until = Some(until);
            state.last_outcome = Some("failure".into());
        }
        if !self
            .store()
            .await?
            .record_poll_outcome(&feed.id, feed.generation, &state)
            .await?
        {
            tracing::warn!(feed_id = %result.feed_id, "Dropping stale Feeds poll outcome");
            return Err(stale());
        }
        outcome.map(|()| FeedsResponse::Success)
    }
}
