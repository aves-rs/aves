use uuid::Uuid;

use super::database::{FeedsStore, FeedsStoreError};

const UPDATE_TITLE_SQL: &str = include_str!("queries/feeds_update_title.sql");

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct NewItem {
    pub(super) key: String,
    pub(super) title: Option<String>,
    pub(super) article_url: Option<String>,
    pub(super) published_at: Option<i64>,
    pub(super) summary_text: Option<String>,
    pub(super) body_raw: Option<String>,
}

#[derive(Clone, Debug)]
pub(super) struct IngestRequest {
    pub(super) feed_id: String,
    pub(super) generation: i64,
    pub(super) title: Option<String>,
    pub(super) raw: Vec<u8>,
    pub(super) digest: String,
    pub(super) fetched_at: i64,
    pub(super) items: Vec<NewItem>,
    pub(super) baseline: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct NewItemRef {
    pub(super) item_id: String,
    pub(super) key: String,
    pub(super) title: Option<String>,
    pub(super) article_url: Option<String>,
    pub(super) published_at: Option<i64>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct IngestResult {
    pub(super) stale: bool,
    pub(super) unchanged: bool,
    pub(super) snapshot_created: bool,
    pub(super) new_items: Vec<NewItemRef>,
}

impl FeedsStore {
    pub(super) async fn ingest(&self, request: &IngestRequest) -> Result<IngestResult, FeedsStoreError> {
        let mut connection = self.connection().await?;
        let tx = connection.transaction().await?;
        let mut rows = tx
            .query(
                "SELECT last_body_digest FROM feeds WHERE id = ?1 AND generation = ?2",
                (request.feed_id.as_str(), request.generation),
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(IngestResult {
                stale: true,
                ..Default::default()
            });
        };
        let previous: Option<String> = row.get(0)?;
        drop(rows);
        tx.execute(
            UPDATE_TITLE_SQL,
            (request.feed_id.as_str(), request.generation, request.title.as_deref()),
        )
        .await?;
        if previous.as_deref() == Some(request.digest.as_str()) {
            tx.commit().await?;
            return Ok(IngestResult {
                unchanged: true,
                ..Default::default()
            });
        }

        let mut rows = tx
            .query(
                "SELECT id FROM feed_snapshots WHERE feed_id = ?1 AND digest = ?2",
                (request.feed_id.as_str(), request.digest.as_str()),
            )
            .await?;
        let existing = rows
            .next()
            .await?
            .map(|row| row.get::<String>(0))
            .transpose()?;
        drop(rows);
        let snapshot_created = existing.is_none();
        let snapshot_id = existing.unwrap_or_else(|| Uuid::new_v4().to_string());
        if snapshot_created {
            tx.execute(
                include_str!("queries/items_ingest.sql"),
                (
                    snapshot_id.as_str(),
                    request.feed_id.as_str(),
                    request.digest.as_str(),
                    request.raw.clone(),
                    request.fetched_at,
                ),
            )
            .await?;
        }
        tx.execute(
            "UPDATE feeds SET last_body_digest = ?1, initialized = CASE WHEN ?2 = 1 THEN 1 ELSE initialized END WHERE id = ?3",
            (request.digest.as_str(), i64::from(request.baseline), request.feed_id.as_str()),
        ).await?;

        let mut result = IngestResult {
            snapshot_created,
            ..Default::default()
        };
        for item in &request.items {
            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO feed_seen_keys (feed_id, item_key, first_seen_at) VALUES (?1, ?2, ?3)",
                    (request.feed_id.as_str(), item.key.as_str(), request.fetched_at),
                )
                .await?;
            let item_id = if inserted != 0 {
                let id = Uuid::new_v4().to_string();
                tx.execute(
                    "INSERT INTO feed_items (id, feed_id, item_key, title, article_url, published_at, first_seen_at, summary_text, body_raw) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    (id.as_str(), request.feed_id.as_str(), item.key.as_str(), item.title.as_deref(), item.article_url.as_deref(), item.published_at, request.fetched_at, item.summary_text.as_deref(), item.body_raw.as_deref()),
                ).await?;
                result.new_items.push(NewItemRef {
                    item_id: id.clone(),
                    key: item.key.clone(),
                    title: item.title.clone(),
                    article_url: item.article_url.clone(),
                    published_at: item.published_at,
                });
                Some(id)
            } else if snapshot_created {
                let mut rows = tx
                    .query(
                        "SELECT id FROM feed_items WHERE feed_id = ?1 AND item_key = ?2 AND raw_expired = 0",
                        (request.feed_id.as_str(), item.key.as_str()),
                    )
                    .await?;
                let id = rows
                    .next()
                    .await?
                    .map(|row| row.get::<String>(0))
                    .transpose()?;
                drop(rows);
                id
            } else {
                None
            };
            if let Some(item_id) = item_id {
                tx.execute(
                    "INSERT OR IGNORE INTO feed_snapshot_refs (id, item_id, snapshot_id, stored_at) VALUES (?1, ?2, ?3, ?4)",
                    (Uuid::new_v4().to_string(), item_id.as_str(), snapshot_id.as_str(), request.fetched_at),
                ).await?;
                tx.execute(
                    "UPDATE feed_snapshots SET ever_referenced = 1 WHERE id = ?1",
                    (snapshot_id.as_str(),),
                )
                .await?;
            }
        }
        tx.commit().await?;
        Ok(result)
    }

    pub(super) async fn store_enrichment(
        &self,
        item_id: &str,
        feed_id: &str,
        generation: i64,
        html: Option<&str>,
        markdown: Option<&str>,
        now: i64,
    ) -> Result<bool, FeedsStoreError> {
        let connection = self.connection().await?;
        let changed = connection
            .execute(
                include_str!("queries/items_enrichment.sql"),
                (item_id, feed_id, generation, html, markdown, now),
            )
            .await?;
        Ok(changed != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(digest: &str, time: i64) -> IngestRequest {
        IngestRequest {
            feed_id: "feed".into(),
            generation: 1,
            title: None,
            raw: digest.as_bytes().to_vec(),
            digest: digest.into(),
            fetched_at: time,
            baseline: false,
            items: vec![NewItem {
                key: "key".into(),
                title: None,
                article_url: None,
                published_at: None,
                summary_text: None,
                body_raw: None,
            }],
        }
    }

    async fn setup() -> (tempfile::TempDir, FeedsStore) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = FeedsStore::open(dir.path()).await.expect("open store");
        store.connection().await.expect("connect").execute(
            "INSERT INTO feeds (id, url, interval_seconds, enabled, full_text, markdown, raw_retention_kind, html_retention_kind, markdown_retention_kind, generation, created_at, updated_at) VALUES ('feed', 'https://example.invalid', 900, 1, 0, 0, 'forever', 'forever', 'forever', 1, 0, 0)", (),
        ).await.expect("insert feed");
        (dir, store)
    }

    async fn count(store: &FeedsStore, sql: &str) -> i64 {
        let connection = store.connection().await.expect("connect");
        let mut rows = connection.query(sql, ()).await.expect("query");
        rows.next()
            .await
            .expect("read")
            .expect("row")
            .get(0)
            .expect("count")
    }

    #[tokio::test]
    async fn feed_title_commits_with_items_and_on_unchanged_body() {
        let (_dir, store) = setup().await;
        let mut input = request("a", 10);
        input.title = Some("First".into());
        assert_eq!(store.ingest(&input).await.unwrap().new_items.len(), 1);
        assert_eq!(
            store
                .get_feed("feed")
                .await
                .unwrap()
                .unwrap()
                .title
                .as_deref(),
            Some("First")
        );

        input.title = Some("Updated".into());
        assert!(store.ingest(&input).await.unwrap().unchanged);
        assert_eq!(store.list_feeds().await.unwrap()[0].title.as_deref(), Some("Updated"));

        input.generation += 1;
        input.title = None;
        assert!(store.ingest(&input).await.unwrap().stale);
        assert_eq!(
            store
                .get_feed("feed")
                .await
                .unwrap()
                .unwrap()
                .title
                .as_deref(),
            Some("Updated")
        );
    }

    #[tokio::test]
    async fn embedded_text_is_stored_separately_from_snapshot() {
        let (_dir, store) = setup().await;
        let mut input = request("snapshot xml", 10);
        input.items[0].summary_text = Some("summary".into());
        input.items[0].body_raw = Some("entry body".into());
        let item = store.ingest(&input).await.unwrap().new_items.remove(0);
        let (_, snapshot, summary, body) = store.get_item_detail(&item.item_id).await.unwrap().unwrap();
        assert_eq!(snapshot.as_deref(), Some(b"snapshot xml".as_slice()));
        assert_eq!(summary.as_deref(), Some("summary"));
        assert_eq!(body.as_deref(), Some("entry body"));
    }

    #[tokio::test]
    async fn baseline_dedup_and_digest_survive_snapshot_expiry() {
        let (_dir, store) = setup().await;
        let mut first = request("a", 10);
        first.baseline = true;
        let result = store.ingest(&first).await.expect("ingest");
        assert!(result.snapshot_created);
        assert_eq!(result.new_items.len(), 1);
        assert_eq!(count(&store, "SELECT initialized FROM feeds").await, 1);
        let second = store.ingest(&request("b", 20)).await.expect("changed");
        assert!(second.snapshot_created && second.new_items.is_empty());
        assert_eq!(count(&store, "SELECT count(*) FROM feed_snapshot_refs").await, 2);
        let connection = store.connection().await.expect("connect");
        connection
            .execute("DELETE FROM feed_snapshot_refs", ())
            .await
            .expect("remove refs");
        connection
            .execute("DELETE FROM feed_snapshots", ())
            .await
            .expect("expire snapshots");
        drop(connection);
        assert!(
            store
                .ingest(&request("b", 30))
                .await
                .expect("unchanged")
                .unchanged
        );
        assert_eq!(count(&store, "SELECT count(*) FROM feed_snapshots").await, 0);
    }

    #[tokio::test]
    async fn terminal_items_and_late_enrichment_do_not_resurrect() {
        let (_dir, store) = setup().await;
        let item = store
            .ingest(&request("a", 10))
            .await
            .expect("first")
            .new_items
            .remove(0);
        assert!(
            store
                .store_enrichment(&item.item_id, "feed", 1, Some("first"), None, 11)
                .await
                .expect("html")
        );
        assert!(
            store
                .store_enrichment(&item.item_id, "feed", 1, Some("replacement"), Some("md"), 12)
                .await
                .expect("markdown")
        );
        assert_eq!(count(&store, "SELECT count(*) FROM feed_items WHERE html = 'first' AND html_stored_at = 11 AND markdown = 'md' AND markdown_stored_at = 12").await, 1);
        let connection = store.connection().await.expect("connect");
        connection
            .execute("DELETE FROM feed_snapshot_refs", ())
            .await
            .expect("expire refs");
        connection
            .execute("UPDATE feed_items SET raw_expired = 1", ())
            .await
            .expect("terminal raw");
        drop(connection);
        assert!(
            store
                .ingest(&request("b", 20))
                .await
                .expect("expired")
                .new_items
                .is_empty()
        );
        assert_eq!(count(&store, "SELECT count(*) FROM feed_snapshot_refs").await, 0);
        let connection = store.connection().await.expect("connect");
        connection
            .execute("DELETE FROM feed_items", ())
            .await
            .expect("purge");
        drop(connection);
        assert!(
            !store
                .store_enrichment(&item.item_id, "feed", 1, Some("late"), None, 30)
                .await
                .expect("late")
        );
        assert!(
            store
                .ingest(&request("c", 30))
                .await
                .expect("purged")
                .new_items
                .is_empty()
        );
        assert_eq!(count(&store, "SELECT count(*) FROM feed_items").await, 0);
        let mut stale = request("d", 40);
        stale.generation = 0;
        assert!(store.ingest(&stale).await.expect("stale").stale);
        assert_eq!(count(&store, "SELECT count(*) FROM feed_snapshots").await, 3);
    }
}
