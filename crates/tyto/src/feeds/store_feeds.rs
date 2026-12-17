use turso::{Error as TursoError, Row};

use super::database::{FeedsStore, FeedsStoreError};
use super::types::{FeedRetention, RetentionPolicy};

const INSERT_SQL: &str = include_str!("queries/feeds_insert.sql");
const GET_SQL: &str = include_str!("queries/feeds_get.sql");
const LIST_SQL: &str = include_str!("queries/feeds_list.sql");
const UPDATE_SETTINGS_SQL: &str = include_str!("queries/feeds_update_settings.sql");

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct FeedRow {
    pub(super) id: String,
    pub(super) url: String,
    pub(super) title: Option<String>,
    pub(super) interval_seconds: i64,
    pub(super) enabled: bool,
    pub(super) full_text: bool,
    pub(super) markdown: bool,
    pub(super) retention: FeedRetention,
    pub(super) generation: i64,
    pub(super) initialized: bool,
    pub(super) next_poll_at: Option<i64>,
    pub(super) consecutive_failures: i64,
    pub(super) backoff_until: Option<i64>,
    pub(super) last_outcome: Option<String>,
    pub(super) etag: Option<String>,
    pub(super) last_modified: Option<String>,
    pub(super) last_body_digest: Option<String>,
    pub(super) created_at: i64,
    pub(super) updated_at: i64,
}

fn encode_policy(policy: RetentionPolicy) -> (&'static str, Option<i64>) {
    match policy {
        RetentionPolicy::Forever => ("forever", None),
        RetentionPolicy::AfterStorageDays { days } => ("after_storage", Some(i64::from(days))),
        RetentionPolicy::AfterMarkReadDays { days } => ("after_mark_read", Some(i64::from(days))),
    }
}

fn decode_policy(row: &Row, index: usize) -> Result<RetentionPolicy, FeedsStoreError> {
    let kind: String = row.get(index)?;
    let days: Option<i64> = row.get(index + 1)?;
    match (kind.as_str(), days) {
        ("forever", None) => Ok(RetentionPolicy::Forever),
        ("after_storage", Some(days)) if (0..=i64::from(u32::MAX)).contains(&days) => {
            Ok(RetentionPolicy::AfterStorageDays { days: days as u32 })
        }
        ("after_mark_read", Some(days)) if (0..=i64::from(u32::MAX)).contains(&days) => {
            Ok(RetentionPolicy::AfterMarkReadDays { days: days as u32 })
        }
        _ => Err(TursoError::Corrupt("invalid feed retention policy".into()).into()),
    }
}

pub(super) fn read_feed(row: &Row) -> Result<FeedRow, FeedsStoreError> {
    Ok(FeedRow {
        id: row.get(0)?,
        url: row.get(1)?,
        title: row.get(23)?,
        interval_seconds: row.get(2)?,
        enabled: row.get::<i64>(3)? != 0,
        full_text: row.get::<i64>(4)? != 0,
        markdown: row.get::<i64>(5)? != 0,
        retention: FeedRetention {
            raw: decode_policy(row, 6)?,
            html: decode_policy(row, 8)?,
            markdown: decode_policy(row, 10)?,
        },
        generation: row.get(12)?,
        initialized: row.get::<i64>(13)? != 0,
        next_poll_at: row.get(14)?,
        consecutive_failures: row.get(15)?,
        backoff_until: row.get(16)?,
        last_outcome: row.get(17)?,
        etag: row.get(18)?,
        last_modified: row.get(19)?,
        last_body_digest: row.get(20)?,
        created_at: row.get(21)?,
        updated_at: row.get(22)?,
    })
}

impl FeedsStore {
    pub(super) async fn insert_feed(&self, value: &FeedRow) -> Result<(), FeedsStoreError> {
        let (raw_kind, raw_days) = encode_policy(value.retention.raw);
        let (html_kind, html_days) = encode_policy(value.retention.html);
        let (markdown_kind, markdown_days) = encode_policy(value.retention.markdown);
        self.connection()
            .await?
            .execute(
                INSERT_SQL,
                turso::params![
                    value.id.clone(),
                    value.url.clone(),
                    value.interval_seconds,
                    i64::from(value.enabled),
                    i64::from(value.full_text),
                    i64::from(value.markdown),
                    raw_kind,
                    raw_days,
                    html_kind,
                    html_days,
                    markdown_kind,
                    markdown_days,
                    value.generation,
                    i64::from(value.initialized),
                    value.next_poll_at,
                    value.consecutive_failures,
                    value.backoff_until,
                    value.last_outcome.clone(),
                    value.etag.clone(),
                    value.last_modified.clone(),
                    value.last_body_digest.clone(),
                    value.created_at,
                    value.updated_at
                ],
            )
            .await?;
        Ok(())
    }

    pub(super) async fn get_feed(&self, id: &str) -> Result<Option<FeedRow>, FeedsStoreError> {
        let connection = self.connection().await?;
        let mut rows = connection.query(GET_SQL, (id,)).await?;
        rows.next().await?.as_ref().map(read_feed).transpose()
    }

    pub(super) async fn list_feeds(&self) -> Result<Vec<FeedRow>, FeedsStoreError> {
        let connection = self.connection().await?;
        let mut rows = connection.query(LIST_SQL, ()).await?;
        let mut feeds = Vec::new();
        while let Some(row) = rows.next().await? {
            feeds.push(read_feed(&row)?);
        }
        Ok(feeds)
    }

    pub(super) async fn update_feed_settings(&self, value: &FeedRow) -> Result<(), FeedsStoreError> {
        let (raw_kind, raw_days) = encode_policy(value.retention.raw);
        let (html_kind, html_days) = encode_policy(value.retention.html);
        let (markdown_kind, markdown_days) = encode_policy(value.retention.markdown);
        self.connection()
            .await?
            .execute(
                UPDATE_SETTINGS_SQL,
                turso::params![
                    value.id.clone(),
                    value.url.clone(),
                    value.interval_seconds,
                    i64::from(value.full_text),
                    i64::from(value.markdown),
                    raw_kind,
                    raw_days,
                    html_kind,
                    html_days,
                    markdown_kind,
                    markdown_days,
                    value.generation,
                    value.next_poll_at,
                    value.consecutive_failures,
                    value.backoff_until,
                    value.last_outcome.clone(),
                    value.etag.clone(),
                    value.last_modified.clone(),
                    value.last_body_digest.clone(),
                    value.updated_at,
                    value.title.clone()
                ],
            )
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feed() -> FeedRow {
        FeedRow {
            id: "feed-1".into(),
            url: "https://example.org/feed".into(),
            title: None,
            interval_seconds: 900,
            enabled: true,
            full_text: true,
            markdown: true,
            retention: FeedRetention {
                raw: RetentionPolicy::Forever,
                html: RetentionPolicy::AfterStorageDays { days: 7 },
                markdown: RetentionPolicy::AfterMarkReadDays { days: 30 },
            },
            generation: 2,
            initialized: true,
            next_poll_at: Some(100),
            consecutive_failures: 3,
            backoff_until: Some(200),
            last_outcome: Some("failure".into()),
            etag: Some("etag".into()),
            last_modified: Some("date".into()),
            last_body_digest: Some("digest".into()),
            created_at: 10,
            updated_at: 20,
        }
    }

    #[tokio::test]
    async fn feed_rows_round_trip_and_url_edit_preserves_identity() {
        let dir = tempfile::tempdir().unwrap();
        let store = FeedsStore::open(dir.path()).await.unwrap();
        let original = feed();
        store.insert_feed(&original).await.unwrap();
        let mut second = feed();
        second.id = "feed-2".into();
        second.last_body_digest = None;
        store.insert_feed(&second).await.unwrap();
        assert_eq!(store.get_feed(&original.id).await.unwrap(), Some(original.clone()));
        assert_eq!(store.get_feed(&second.id).await.unwrap(), Some(second.clone()));
        assert_eq!(store.list_feeds().await.unwrap(), vec![original.clone(), second]);
        assert!(store.get_feed("missing").await.unwrap().is_none());

        let mut edited = original.clone();
        edited.url = "https://example.org/new".into();
        edited.interval_seconds = 60;
        edited.full_text = false;
        edited.markdown = false;
        edited.retention = FeedRetention::default();
        edited.generation += 1;
        edited.next_poll_at = None;
        edited.consecutive_failures = 0;
        edited.backoff_until = None;
        edited.last_outcome = None;
        edited.etag = None;
        edited.last_modified = None;
        edited.last_body_digest = None;
        edited.updated_at = 30;
        edited.created_at = 999;
        edited.initialized = false;
        edited.enabled = false;
        store.update_feed_settings(&edited).await.unwrap();
        edited.created_at = original.created_at;
        edited.initialized = original.initialized;
        edited.enabled = original.enabled;
        assert_eq!(store.get_feed(&original.id).await.unwrap(), Some(edited));
    }
}
