use aves::utils::uuid::SpectaUuid;
use uuid::Uuid;

use super::actor::Actor;
use super::database::FeedsStoreError;
use super::error::FeedsError;
use super::messages::FeedsResponse;
use super::store_feeds::FeedRow;
use super::store_item_reads::ItemRow;
use super::types::{
    EditFeed, FEEDS_DEFAULT_INTERVAL_SECONDS, FEEDS_ITEM_PAGE_MAX, FeedEnrichment, FeedItemDetail, FeedItemSummary,
    FeedRecord, NewFeed,
};

fn feed_record(row: FeedRow) -> Result<FeedRecord, FeedsError> {
    let invalid = |reason: &str| FeedsError::Store { reason: reason.into() };
    Ok(FeedRecord {
        id: SpectaUuid(Uuid::parse_str(&row.id).map_err(|_| invalid("invalid stored feed ID"))?),
        url: row.url,
        title: row.title,
        interval_seconds: u32::try_from(row.interval_seconds).map_err(|_| invalid("invalid stored interval"))?,
        enabled: row.enabled,
        enrichment: FeedEnrichment {
            full_text: row.full_text,
            markdown: row.markdown,
        },
        retention: row.retention,
        initialized: row.initialized,
        next_poll_at: row.next_poll_at,
        consecutive_failures: u32::try_from(row.consecutive_failures)
            .map_err(|_| invalid("invalid stored failure count"))?,
        backoff_until: row.backoff_until,
        last_outcome: row.last_outcome,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

fn item_summary(row: &ItemRow) -> Result<FeedItemSummary, FeedsError> {
    let parse = |value: &str| {
        Uuid::parse_str(value)
            .map(SpectaUuid)
            .map_err(|_| FeedsError::Store {
                reason: "invalid stored item or feed ID".into(),
            })
    };
    Ok(FeedItemSummary {
        id: parse(&row.id)?,
        feed_id: parse(&row.feed_id)?,
        title: row.title.clone(),
        url: row.article_url.clone(),
        published_at: row.published_at,
        first_seen_at: row.first_seen_at,
        read_at: row.read_at,
        has_raw: row.has_live_raw,
        has_html: row.html.is_some(),
        has_markdown: row.markdown.is_some(),
    })
}

fn missing_feed(id: Uuid) -> FeedsError {
    FeedsError::NotFound {
        what: format!("feed {id}"),
    }
}

fn item_error(error: FeedsStoreError) -> FeedsError {
    match error {
        FeedsStoreError::NotFound(_) => FeedsError::ItemPurged,
        error => error.into(),
    }
}

impl Actor {
    pub(super) async fn create_feed(&mut self, input: NewFeed) -> Result<FeedsResponse, FeedsError> {
        input.validate()?;
        let now = (self.clock)();
        let enabled = input.enabled.unwrap_or(true);
        let row = FeedRow {
            id: Uuid::new_v4().to_string(),
            url: input.url,
            title: None,
            interval_seconds: i64::from(
                input
                    .interval_seconds
                    .unwrap_or(FEEDS_DEFAULT_INTERVAL_SECONDS),
            ),
            enabled,
            full_text: input.enrichment.full_text,
            markdown: input.enrichment.markdown,
            retention: input.retention.unwrap_or_default(),
            generation: 0,
            initialized: false,
            next_poll_at: enabled.then_some(now),
            consecutive_failures: 0,
            backoff_until: None,
            last_outcome: None,
            etag: None,
            last_modified: None,
            last_body_digest: None,
            created_at: now,
            updated_at: now,
        };
        self.store().await?.insert_feed(&row).await?;
        Ok(FeedsResponse::Feed {
            feed: feed_record(row)?,
        })
    }

    pub(super) async fn list_feeds(&mut self) -> Result<FeedsResponse, FeedsError> {
        let feeds = self
            .store()
            .await?
            .list_feeds()
            .await?
            .into_iter()
            .map(feed_record)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(FeedsResponse::Feeds { feeds })
    }

    pub(super) async fn edit_feed(&mut self, id: Uuid, input: EditFeed) -> Result<FeedsResponse, FeedsError> {
        input.validate()?;
        let mut row = self
            .store()
            .await?
            .get_feed(&id.to_string())
            .await?
            .ok_or_else(|| missing_feed(id))?;
        let url_changed = input.url.as_ref().is_some_and(|url| *url != row.url);
        if let Some(url) = input.url {
            row.url = url;
        }
        if let Some(interval) = input.interval_seconds {
            row.interval_seconds = i64::from(interval);
        }
        if let Some(enrichment) = input.enrichment {
            row.full_text = enrichment.full_text;
            row.markdown = enrichment.markdown;
        }
        if let Some(retention) = input.retention {
            row.retention = retention;
        }
        NewFeed {
            url: row.url.clone(),
            interval_seconds: Some(u32::try_from(row.interval_seconds).map_err(|_| FeedsError::Store {
                reason: "invalid stored interval".into(),
            })?),
            enabled: Some(row.enabled),
            enrichment: FeedEnrichment {
                full_text: row.full_text,
                markdown: row.markdown,
            },
            retention: Some(row.retention.clone()),
        }
        .validate()?;
        let now = (self.clock)();
        if url_changed {
            row.title = None;
            row.generation = row
                .generation
                .checked_add(1)
                .ok_or_else(|| FeedsError::Internal {
                    reason: "feed generation exhausted".into(),
                })?;
            row.etag = None;
            row.last_modified = None;
            row.last_body_digest = None;
            row.consecutive_failures = 0;
            row.backoff_until = None;
            row.last_outcome = None;
            row.next_poll_at = row.enabled.then_some(now);
        }
        row.updated_at = now;
        self.store().await?.update_feed_settings(&row).await?;
        if url_changed {
            self.cancel_feed_work(id);
        }
        Ok(FeedsResponse::Feed {
            feed: feed_record(row)?,
        })
    }

    pub(super) async fn set_feed_enabled(&mut self, id: Uuid, enabled: bool) -> Result<FeedsResponse, FeedsError> {
        let now = (self.clock)();
        let store = self.store().await?;
        store
            .get_feed(&id.to_string())
            .await?
            .ok_or_else(|| missing_feed(id))?;
        store
            .set_enabled(&id.to_string(), enabled, enabled.then_some(now), now)
            .await?;
        self.cancel_feed_work(id);
        Ok(FeedsResponse::Success)
    }

    pub(super) async fn delete_feed(&mut self, id: Uuid) -> Result<FeedsResponse, FeedsError> {
        // Baseline enrichments need not have a pending dispatch; look up their owner before deletion.
        let enriching: Vec<String> = self.enriching.iter().cloned().collect();
        let mut owned = Vec::new();
        for item_id in enriching {
            if self
                .store()
                .await?
                .get_item_detail(&item_id)
                .await?
                .is_some_and(|(item, _, _, _)| item.feed_id == id.to_string())
            {
                owned.push(item_id);
            }
        }
        if !self.store().await?.delete_feed(&id.to_string()).await? {
            return Err(missing_feed(id));
        }
        self.cancel_feed_work(id);
        for item in owned {
            self.enriching.remove(&item);
        }
        Ok(FeedsResponse::Success)
    }

    pub(super) async fn list_feed_items(
        &mut self,
        feed_id: Uuid,
        offset: u32,
        limit: u32,
    ) -> Result<FeedsResponse, FeedsError> {
        let rows = self
            .store()
            .await?
            .list_items(&feed_id.to_string(), offset, limit.min(FEEDS_ITEM_PAGE_MAX))
            .await?;
        let items = rows
            .iter()
            .map(item_summary)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(FeedsResponse::Items { items })
    }

    pub(super) async fn read_feed_item(&mut self, item_id: Uuid) -> Result<FeedsResponse, FeedsError> {
        let (row, raw_xml, summary_text, body_raw) = self
            .store()
            .await?
            .get_item_detail(&item_id.to_string())
            .await?
            .ok_or(FeedsError::ItemPurged)?;
        let summary = item_summary(&row)?;
        Ok(FeedsResponse::Item {
            item: FeedItemDetail {
                summary,
                summary_text,
                body_raw,
                body_html: row.html.clone(),
                body_markdown: row.markdown.clone(),
                html: row.html,
                markdown: row.markdown,
                raw_xml,
            },
        })
    }

    pub(super) async fn mark_feed_item_read(&mut self, item_id: Uuid) -> Result<FeedsResponse, FeedsError> {
        let now = (self.clock)();
        self.store()
            .await?
            .mark_read(&item_id.to_string(), now)
            .await
            .map_err(item_error)?;
        Ok(FeedsResponse::Success)
    }

    pub(super) async fn mark_feed_item_unread(&mut self, item_id: Uuid) -> Result<FeedsResponse, FeedsError> {
        self.store()
            .await?
            .mark_unread(&item_id.to_string())
            .await
            .map_err(item_error)?;
        Ok(FeedsResponse::Success)
    }
}
