use super::database::{FeedsStore, FeedsStoreError};
use super::store_feeds::{FeedRow, read_feed};

const DUE_SQL: &str = include_str!("queries/feeds_due.sql");
const SET_ENABLED_SQL: &str = include_str!("queries/feeds_set_enabled.sql");
const RECORD_POLL_SQL: &str = include_str!("queries/feeds_record_poll.sql");
const DELETE_SQL: &str = include_str!("queries/feeds_delete.sql");

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PollState {
    pub(super) next_poll_at: i64,
    pub(super) consecutive_failures: i64,
    pub(super) backoff_until: Option<i64>,
    pub(super) last_outcome: Option<String>,
    pub(super) etag: Option<String>,
    pub(super) last_modified: Option<String>,
    pub(super) mark_initialized: bool,
}

impl FeedsStore {
    pub(super) async fn due_feeds(&self, now: i64) -> Result<Vec<FeedRow>, FeedsStoreError> {
        let connection = self.connection().await?;
        let mut rows = connection.query(DUE_SQL, (now,)).await?;
        let mut feeds = Vec::new();
        while let Some(row) = rows.next().await? {
            feeds.push(read_feed(&row)?);
        }
        Ok(feeds)
    }

    pub(super) async fn set_enabled(
        &self,
        id: &str,
        enabled: bool,
        next_poll_at: Option<i64>,
        now: i64,
    ) -> Result<(), FeedsStoreError> {
        self.connection()
            .await?
            .execute(SET_ENABLED_SQL, (id, i64::from(enabled), next_poll_at, now))
            .await?;
        Ok(())
    }

    pub(super) async fn record_poll_outcome(
        &self,
        id: &str,
        generation: i64,
        state: &PollState,
    ) -> Result<bool, FeedsStoreError> {
        let changed = self
            .connection()
            .await?
            .execute(
                RECORD_POLL_SQL,
                (
                    id,
                    generation,
                    state.next_poll_at,
                    state.consecutive_failures,
                    state.backoff_until,
                    state.last_outcome.as_deref(),
                    state.etag.as_deref(),
                    state.last_modified.as_deref(),
                    i64::from(state.mark_initialized),
                ),
            )
            .await?;
        Ok(changed != 0)
    }

    pub(super) async fn delete_feed(&self, id: &str) -> Result<bool, FeedsStoreError> {
        let mut connection = self.connection().await?;
        let tx = connection.transaction().await?;
        let mut deleted = false;
        for sql in DELETE_SQL
            .split(';')
            .map(str::trim)
            .filter(|sql| !sql.is_empty())
        {
            deleted = tx.execute(sql, (id,)).await? != 0;
        }
        tx.commit().await?;
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn setup() -> (tempfile::TempDir, FeedsStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = FeedsStore::open(dir.path()).await.unwrap();
        let connection = store.connection().await.unwrap();
        for id in ["a", "b"] {
            connection.execute("INSERT INTO feeds (id, url, interval_seconds, enabled, full_text, markdown, raw_retention_kind, html_retention_kind, markdown_retention_kind, created_at, updated_at) VALUES (?1, 'https://example.invalid', 900, 1, 0, 0, 'forever', 'forever', 'forever', 0, 0)", (id,)).await.unwrap();
        }
        (dir, store)
    }

    #[tokio::test]
    async fn due_and_generation_fence_poll_updates() {
        let (_dir, store) = setup().await;
        assert_eq!(store.due_feeds(10).await.unwrap().len(), 2);
        let state = PollState {
            next_poll_at: 20,
            consecutive_failures: 2,
            backoff_until: Some(30),
            last_outcome: Some("failure".into()),
            etag: Some("tag".into()),
            last_modified: Some("date".into()),
            mark_initialized: true,
        };
        assert!(store.record_poll_outcome("a", 0, &state).await.unwrap());
        assert_eq!(store.due_feeds(20).await.unwrap().len(), 1);
        assert_eq!(store.due_feeds(30).await.unwrap().len(), 2);
        store.set_enabled("a", false, None, 40).await.unwrap();
        let before = store.get_feed("a").await.unwrap().unwrap();
        assert_eq!(before.generation, 1);
        assert!(before.initialized);
        assert!(!store.record_poll_outcome("a", 0, &state).await.unwrap());
        assert!(
            !store
                .record_poll_outcome("missing", 0, &state)
                .await
                .unwrap()
        );
        assert_eq!(store.get_feed("a").await.unwrap(), Some(before));
        assert_eq!(store.due_feeds(100).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn delete_removes_only_the_selected_feeds_data() {
        let (_dir, store) = setup().await;
        let connection = store.connection().await.unwrap();
        for id in ["a", "b"] {
            connection
                .execute(
                    "INSERT INTO feed_items (id, feed_id, item_key, first_seen_at) VALUES (?1, ?1, ?1, 0)",
                    (id,),
                )
                .await
                .unwrap();
            connection
                .execute(
                    "INSERT INTO feed_snapshots (id, feed_id, digest, body, fetched_at) VALUES (?1, ?1, ?1, X'00', 0)",
                    (id,),
                )
                .await
                .unwrap();
            connection
                .execute(
                    "INSERT INTO feed_snapshot_refs (id, item_id, snapshot_id, stored_at) VALUES (?1, ?1, ?1, 0)",
                    (id,),
                )
                .await
                .unwrap();
            connection
                .execute(
                    "INSERT INTO feed_seen_keys (feed_id, item_key, first_seen_at) VALUES (?1, ?1, 0)",
                    (id,),
                )
                .await
                .unwrap();
        }
        drop(connection);
        assert!(store.delete_feed("a").await.unwrap());
        assert!(!store.delete_feed("a").await.unwrap());
        let connection = store.connection().await.unwrap();
        for sql in [
            "SELECT count(*) FROM feeds WHERE id = 'b'",
            "SELECT count(*) FROM feed_items WHERE feed_id = 'b'",
            "SELECT count(*) FROM feed_snapshots WHERE feed_id = 'b'",
            "SELECT count(*) FROM feed_snapshot_refs WHERE item_id = 'b'",
            "SELECT count(*) FROM feed_seen_keys WHERE feed_id = 'b'",
        ] {
            let mut rows = connection.query(sql, ()).await.unwrap();
            assert_eq!(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 1);
        }
        for sql in [
            "SELECT count(*) FROM feeds WHERE id = 'a'",
            "SELECT count(*) FROM feed_items WHERE feed_id = 'a'",
            "SELECT count(*) FROM feed_snapshots WHERE feed_id = 'a'",
            "SELECT count(*) FROM feed_snapshot_refs WHERE item_id = 'a'",
            "SELECT count(*) FROM feed_seen_keys WHERE feed_id = 'a'",
        ] {
            let mut rows = connection.query(sql, ()).await.unwrap();
            assert_eq!(rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(), 0);
        }
    }
}
