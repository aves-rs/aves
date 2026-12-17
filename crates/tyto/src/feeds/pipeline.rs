use aves::utils::uuid::SpectaUuid;
use uuid::Uuid;

use super::actor::{Actor, EnrichmentResult, PendingDispatch};
use super::enrichment::{self, EnrichedArtifacts, EnrichmentOptions};
use super::error::FeedsError;
use super::flow::{self, DispatchItem};
use super::ingest;
use super::messages::{FeedItemEnrichmentFailure, FeedsBroadcast};
use super::store_feeds::FeedRow;
use super::store_items::{IngestRequest, NewItem};

impl Actor {
    async fn pipeline_live(&mut self, feed_id: &str, generation: i64, epoch: u64) -> Result<bool, FeedsError> {
        if !self.running || self.epoch != epoch {
            tracing::warn!(%feed_id, "Dropping stale Feeds pipeline result");
            return Ok(false);
        }
        let live = self
            .store()
            .await?
            .get_feed(feed_id)
            .await?
            .is_some_and(|feed| feed.enabled && feed.generation == generation);
        if !live {
            tracing::warn!(%feed_id, "Dropping result for changed or disabled feed");
        }
        Ok(live)
    }

    pub(super) async fn commit_fetched(
        &mut self,
        feed: &FeedRow,
        epoch: u64,
        base: &url::Url,
        body: Vec<u8>,
        _validators: (Option<String>, Option<String>),
        fetched_at: i64,
    ) -> Result<(), FeedsError> {
        if !self.pipeline_live(&feed.id, feed.generation, epoch).await? {
            return Ok(());
        }
        let parsed = ingest::parse_feed(&body, base).map_err(|error| FeedsError::Parse {
            reason: error.to_string(),
        })?;
        let feed_id = Uuid::parse_str(&feed.id).map_err(|error| FeedsError::Internal {
            reason: error.to_string(),
        })?;
        let baseline = !feed.initialized;
        let request = IngestRequest {
            feed_id: feed.id.clone(),
            generation: feed.generation,
            title: parsed.title,
            digest: ingest::body_digest(&body),
            raw: body,
            fetched_at,
            baseline,
            items: parsed
                .items
                .into_iter()
                .map(|item| NewItem {
                    key: item.key,
                    title: item.title,
                    article_url: item.article_url,
                    published_at: item.published_at,
                    summary_text: item.summary_text,
                    body_raw: item.body_raw,
                })
                .collect(),
        };
        let result = self.store().await?.ingest(&request).await?;
        if result.stale {
            tracing::warn!(feed_id = %feed.id, "Dropping stale Feeds ingest");
            return Ok(());
        }
        if result.unchanged {
            tracing::debug!(feed_id = %feed.id, "Feed body unchanged");
            return Ok(());
        }
        for item in result.new_items {
            let item_id = item.item_id;
            let article_url = item.article_url;
            if !baseline {
                self.pending_dispatch.insert(
                    item_id.clone(),
                    PendingDispatch {
                        feed_id,
                        generation: feed.generation,
                        epoch,
                        item: DispatchItem {
                            item_id: item_id.clone(),
                            title: item.title,
                            url: article_url.clone(),
                            published_at: item.published_at,
                            html: None,
                            markdown: None,
                        },
                        awaiting_enrichment: feed.full_text,
                    },
                );
            }
            if feed.full_text {
                self.enriching.insert(item_id.clone());
                let tx = self.enrich_tx.clone();
                let fetcher = self.fetcher.clone();
                let slots = self.fetch_slots.clone();
                let generation = feed.generation;
                let mut cancel = self.feed_cancellation(feed_id);
                let options = EnrichmentOptions {
                    full_text: true,
                    markdown: feed.markdown,
                };
                self.tasks.spawn(async move {
                    let permit = tokio::select! {
                        biased;
                        _ = cancel.changed() => None,
                        permit = slots.acquire_owned() => permit.ok(),
                    };
                    let cancelled = *cancel.borrow();
                    let artifacts = match permit {
                        Some(_permit) if !cancelled => {
                            enrichment::enrich(fetcher.as_ref(), article_url.as_deref(), options).await
                        }
                        _ => EnrichedArtifacts::default(),
                    };
                    let _ = tx
                        .send(EnrichmentResult {
                            feed_id,
                            generation,
                            epoch,
                            item_id,
                            artifacts,
                        })
                        .await;
                });
            } else {
                self.publish_item_received(feed_id, &item_id, None).await;
                if !baseline {
                    self.dispatch_pending(&item_id).await;
                }
            }
        }
        Ok(())
    }

    pub(super) async fn handle_enrichment_result(&mut self, result: EnrichmentResult) {
        self.enriching.remove(&result.item_id);
        let feed_id = result.feed_id.to_string();
        match self
            .pipeline_live(&feed_id, result.generation, result.epoch)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                self.pending_dispatch.remove(&result.item_id);
                return;
            }
            Err(error) => {
                tracing::warn!(%error, %feed_id, "Could not validate enrichment result");
                self.pending_dispatch.remove(&result.item_id);
                return;
            }
        }
        let now = (self.clock)();
        let stored = match self.store().await {
            Ok(store) => {
                store
                    .store_enrichment(
                        &result.item_id,
                        &feed_id,
                        result.generation,
                        result.artifacts.html.as_deref(),
                        result.artifacts.markdown.as_deref(),
                        now,
                    )
                    .await
            }
            Err(error) => {
                tracing::warn!(%error, %feed_id, "Could not open Feeds store for enrichment");
                self.publish_item_received(
                    result.feed_id,
                    &result.item_id,
                    Some(FeedItemEnrichmentFailure::StorageFailed),
                )
                .await;
                self.pending_dispatch.remove(&result.item_id);
                return;
            }
        };
        match stored {
            Ok(true) => {
                self.publish_item_received(result.feed_id, &result.item_id, result.artifacts.failure)
                    .await
            }
            Ok(false) => tracing::debug!(item_id = %result.item_id, "Enrichment item no longer exists"),
            Err(error) => {
                tracing::warn!(%error, item_id = %result.item_id, "Could not store enrichment");
                self.publish_item_received(
                    result.feed_id,
                    &result.item_id,
                    Some(FeedItemEnrichmentFailure::StorageFailed),
                )
                .await;
            }
        }
        if let Some(pending) = self.pending_dispatch.get_mut(&result.item_id) {
            if pending.feed_id != result.feed_id
                || pending.generation != result.generation
                || pending.epoch != result.epoch
            {
                return;
            }
            pending.item.html = result.artifacts.html;
            pending.item.markdown = result.artifacts.markdown;
            pending.awaiting_enrichment = false;
        }
        self.dispatch_pending(&result.item_id).await;
    }

    async fn publish_item_received(
        &mut self,
        feed_id: Uuid,
        item_id: &str,
        failure: Option<FeedItemEnrichmentFailure>,
    ) {
        let Ok(id) = Uuid::parse_str(item_id) else {
            tracing::warn!(%item_id, "Invalid stored Feeds item ID");
            return;
        };
        let feed_id = SpectaUuid(feed_id);
        let item_id = SpectaUuid(id);
        let _ = self
            .broadcast_tx
            .send(FeedsBroadcast::FeedItemReceived { feed_id, item_id })
            .await;
        if let Some(reason) = failure {
            let _ = self
                .broadcast_tx
                .send(FeedsBroadcast::FeedItemEnrichmentFailed {
                    feed_id,
                    item_id,
                    reason,
                })
                .await;
        }
    }

    pub(super) async fn dispatch_pending(&mut self, item_id: &str) {
        let Some(pending) = self.pending_dispatch.remove(item_id) else {
            return;
        };
        if pending.awaiting_enrichment || self.startup_inventory_version.is_some() {
            self.pending_dispatch.insert(item_id.to_owned(), pending);
            return;
        }
        match self
            .pipeline_live(&pending.feed_id.to_string(), pending.generation, pending.epoch)
            .await
        {
            Ok(true) => {
                let triggers: Vec<_> = self
                    .inventory
                    .iter()
                    .filter_map(|(&trigger, &feed)| (feed == pending.feed_id).then_some(trigger))
                    .collect();
                for trigger in triggers {
                    let flows = self.flows.clone();
                    let item = pending.item.clone();
                    let feed_id = pending.feed_id;
                    let cancel = self.feed_cancellation(feed_id);
                    self.tasks.spawn(async move {
                        if !*cancel.borrow() {
                            flow::fire_trigger(&flows, trigger, feed_id, &item).await;
                        }
                    });
                }
            }
            Ok(false) => {}
            Err(error) => tracing::warn!(%error, item_id, "Could not validate Feeds dispatch"),
        }
    }
}
