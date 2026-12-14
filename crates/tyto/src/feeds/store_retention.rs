//! Retention anchors; expiry is derived by the sweep from the current policies.

use std::collections::HashSet;

use turso::Row;

use super::database::{FeedsStore, FeedsStoreError};
use super::types::RetentionPolicy;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RefAnchor {
    pub(super) ref_id: String,
    pub(super) stored_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ItemRetention {
    pub(super) item_id: String,
    pub(super) feed_id: String,
    pub(super) read_at: Option<i64>,
    pub(super) raw_expired: bool,
    pub(super) refs: Vec<RefAnchor>,
    pub(super) html_stored_at: Option<i64>,
    pub(super) markdown_stored_at: Option<i64>,
    pub(super) raw: RetentionPolicy,
    pub(super) html: RetentionPolicy,
    pub(super) markdown: RetentionPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SnapshotAnchor {
    pub(super) snapshot_id: String,
    pub(super) feed_id: String,
    pub(super) fetched_at: i64,
    pub(super) ever_referenced: bool,
    pub(super) raw: RetentionPolicy,
}

fn policy(row: &Row, index: usize) -> Result<RetentionPolicy, FeedsStoreError> {
    let kind: String = row.get(index)?;
    let days: Option<i64> = row.get(index + 1)?;
    let invalid = || FeedsStoreError::from(turso::Error::Corrupt("invalid feed retention policy".into()));
    match (kind.as_str(), days) {
        ("forever", None) => Ok(RetentionPolicy::Forever),
        ("after_storage", Some(days)) => Ok(RetentionPolicy::AfterStorageDays {
            days: u32::try_from(days)
                .ok()
                .filter(|days| *days > 0)
                .ok_or_else(invalid)?,
        }),
        ("after_mark_read", Some(days)) => Ok(RetentionPolicy::AfterMarkReadDays {
            days: u32::try_from(days)
                .ok()
                .filter(|days| *days > 0)
                .ok_or_else(invalid)?,
        }),
        _ => Err(invalid()),
    }
}

impl FeedsStore {
    pub(super) async fn retention_candidates(&self) -> Result<Vec<ItemRetention>, FeedsStoreError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(include_str!("queries/retention_candidates.sql"), ())
            .await?;
        let mut items: Vec<ItemRetention> = Vec::new();
        while let Some(row) = rows.next().await? {
            let item_id: String = row.get(0)?;
            if items.last().is_none_or(|item| item.item_id != item_id) {
                items.push(ItemRetention {
                    item_id,
                    feed_id: row.get(1)?,
                    read_at: row.get(2)?,
                    raw_expired: row.get::<i64>(3)? != 0,
                    refs: Vec::new(),
                    html_stored_at: row.get(4)?,
                    markdown_stored_at: row.get(5)?,
                    raw: policy(&row, 6)?,
                    html: policy(&row, 8)?,
                    markdown: policy(&row, 10)?,
                });
            }
            if let Some(ref_id) = row.get::<Option<String>>(12)? {
                items
                    .last_mut()
                    .expect("item inserted above")
                    .refs
                    .push(RefAnchor {
                        ref_id,
                        stored_at: row.get(13)?,
                    });
            }
        }
        Ok(items)
    }

    pub(super) async fn expire_refs(
        &self,
        item_id: &str,
        ref_ids: &[String],
        mark_terminal: bool,
    ) -> Result<(), FeedsStoreError> {
        let mut connection = self.connection().await?;
        let tx = connection.transaction().await?;
        for ref_id in ref_ids {
            tx.execute(
                include_str!("queries/retention_expire_refs.sql"),
                (item_id, ref_id.as_str()),
            )
            .await?;
        }
        if mark_terminal {
            tx.execute("UPDATE feed_items SET raw_expired = 1 WHERE id = ?1", (item_id,))
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub(super) async fn clear_html(&self, item_id: &str) -> Result<(), FeedsStoreError> {
        self.connection()
            .await?
            .execute(
                "UPDATE feed_items SET html = NULL, html_stored_at = NULL WHERE id = ?1",
                (item_id,),
            )
            .await?;
        Ok(())
    }

    pub(super) async fn clear_markdown(&self, item_id: &str) -> Result<(), FeedsStoreError> {
        self.connection()
            .await?
            .execute(
                "UPDATE feed_items SET markdown = NULL, markdown_stored_at = NULL WHERE id = ?1",
                (item_id,),
            )
            .await?;
        Ok(())
    }

    pub(super) async fn orphan_snapshots(&self) -> Result<Vec<SnapshotAnchor>, FeedsStoreError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(include_str!("queries/retention_snapshots.sql"), ())
            .await?;
        let mut snapshots = Vec::new();
        while let Some(row) = rows.next().await? {
            snapshots.push(SnapshotAnchor {
                snapshot_id: row.get(0)?,
                feed_id: row.get(1)?,
                fetched_at: row.get(2)?,
                ever_referenced: row.get::<i64>(3)? != 0,
                raw: policy(&row, 4)?,
            });
        }
        Ok(snapshots)
    }

    pub(super) async fn delete_snapshot(&self, snapshot_id: &str) -> Result<(), FeedsStoreError> {
        self.connection().await?.execute("DELETE FROM feed_snapshots WHERE id = ?1 AND NOT EXISTS (SELECT 1 FROM feed_snapshot_refs WHERE snapshot_id = ?1)", (snapshot_id,)).await?;
        Ok(())
    }

    pub(super) async fn purge_items(&self, skip_items: &HashSet<String>) -> Result<usize, FeedsStoreError> {
        let exclusions = serde_json::to_string(skip_items).expect("serializing strings cannot fail");
        let purged = self
            .connection()
            .await?
            .execute(include_str!("queries/retention_purge.sql"), (exclusions.as_str(),))
            .await?;
        Ok(purged as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn fixture() -> (tempfile::TempDir, FeedsStore) {
        let dir = tempfile::tempdir().unwrap();
        let store = FeedsStore::open(dir.path()).await.unwrap();
        let db = store.connection().await.unwrap();
        db.execute_batch("\
            INSERT INTO feeds (id,url,interval_seconds,enabled,full_text,markdown,\
                raw_retention_kind,raw_retention_days,html_retention_kind,html_retention_days,\
                markdown_retention_kind,markdown_retention_days,last_body_digest,created_at,updated_at)\
            VALUES ('f','https://example.org',900,1,1,1,'after_storage',7,'forever',NULL,\
                'after_mark_read',30,'digest',1,1);\
            INSERT INTO feed_items (id,feed_id,item_key,first_seen_at,read_at,html,html_stored_at,markdown,markdown_stored_at)\
                VALUES ('i','f','key',1,2,'html',3,'md',4);\
            INSERT INTO feed_seen_keys VALUES ('f','key',1);\
            INSERT INTO feed_snapshots VALUES ('s','f','body',X'01',5,1);\
            INSERT INTO feed_snapshots VALUES ('empty','f','empty',X'02',6,0);\
            INSERT INTO feed_snapshot_refs VALUES ('r','i','s',7);\
        ").await.unwrap();
        drop(db);
        (dir, store)
    }

    #[tokio::test]
    async fn candidates_include_independent_anchors_and_policies() {
        let (_dir, store) = fixture().await;
        let items = store.retention_candidates().await.unwrap();
        assert_eq!(
            items,
            vec![ItemRetention {
                item_id: "i".into(),
                feed_id: "f".into(),
                read_at: Some(2),
                raw_expired: false,
                refs: vec![RefAnchor {
                    ref_id: "r".into(),
                    stored_at: 7
                }],
                html_stored_at: Some(3),
                markdown_stored_at: Some(4),
                raw: RetentionPolicy::AfterStorageDays { days: 7 },
                html: RetentionPolicy::Forever,
                markdown: RetentionPolicy::AfterMarkReadDays { days: 30 },
            }]
        );
    }

    #[tokio::test]
    async fn expiry_is_item_scoped_and_can_mark_terminal() {
        let (_dir, store) = fixture().await;
        store
            .expire_refs("other", &["r".into()], true)
            .await
            .unwrap();
        assert_eq!(store.retention_candidates().await.unwrap()[0].refs.len(), 1);
        store.expire_refs("i", &["r".into()], false).await.unwrap();
        let item = store.retention_candidates().await.unwrap().pop().unwrap();
        assert!(!item.raw_expired && item.refs.is_empty());
        store.expire_refs("i", &[], true).await.unwrap();
        assert!(store.retention_candidates().await.unwrap()[0].raw_expired);
    }

    #[tokio::test]
    async fn clear_artifacts_removes_values_and_anchors_independently() {
        let (_dir, store) = fixture().await;
        store.clear_html("i").await.unwrap();
        let db = store.connection().await.unwrap();
        let mut rows = db
            .query(
                "SELECT html, html_stored_at, markdown, markdown_stored_at FROM feed_items WHERE id = 'i'",
                (),
            )
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<Option<String>>(0).unwrap(), None);
        assert_eq!(row.get::<Option<i64>>(1).unwrap(), None);
        assert_eq!(row.get::<Option<String>>(2).unwrap().as_deref(), Some("md"));
        drop(rows);
        store.clear_markdown("i").await.unwrap();
        let mut rows = db
            .query("SELECT markdown, markdown_stored_at FROM feed_items WHERE id = 'i'", ())
            .await
            .unwrap();
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<Option<String>>(0).unwrap(), None);
        assert_eq!(row.get::<Option<i64>>(1).unwrap(), None);
    }

    #[tokio::test]
    async fn orphans_and_snapshot_deletion_preserve_digest() {
        let (_dir, store) = fixture().await;
        let before = store.orphan_snapshots().await.unwrap();
        assert_eq!(
            before,
            vec![SnapshotAnchor {
                snapshot_id: "empty".into(),
                feed_id: "f".into(),
                fetched_at: 6,
                ever_referenced: false,
                raw: RetentionPolicy::AfterStorageDays { days: 7 }
            }]
        );
        store.delete_snapshot("s").await.unwrap();
        store.expire_refs("i", &["r".into()], true).await.unwrap();
        let orphans = store.orphan_snapshots().await.unwrap();
        assert!(
            orphans
                .iter()
                .any(|s| s.snapshot_id == "s" && s.ever_referenced && s.fetched_at == 5)
        );
        store.delete_snapshot("s").await.unwrap();
        store.delete_snapshot("empty").await.unwrap();
        assert!(store.orphan_snapshots().await.unwrap().is_empty());
        let db = store.connection().await.unwrap();
        let mut rows = db
            .query("SELECT last_body_digest FROM feeds WHERE id = 'f'", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
            "digest"
        );
    }

    #[tokio::test]
    async fn purge_refuses_live_artifacts_and_refs_and_keeps_seen_key() {
        let (_dir, store) = fixture().await;
        assert_eq!(store.purge_items(&HashSet::new()).await.unwrap(), 0);
        store.clear_html("i").await.unwrap();
        assert_eq!(store.purge_items(&HashSet::new()).await.unwrap(), 0);
        store.clear_markdown("i").await.unwrap();
        assert_eq!(store.purge_items(&HashSet::new()).await.unwrap(), 0);
        store.expire_refs("i", &["r".into()], true).await.unwrap();
        assert_eq!(
            store
                .purge_items(&HashSet::from(["i".into(), "quote'\"\\".into()]))
                .await
                .unwrap(),
            0
        );
        assert_eq!(store.purge_items(&HashSet::new()).await.unwrap(), 1);
        assert_eq!(store.purge_items(&HashSet::new()).await.unwrap(), 0);
        let db = store.connection().await.unwrap();
        let mut rows = db
            .query("SELECT item_key FROM feed_seen_keys WHERE feed_id = 'f'", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next()
                .await
                .unwrap()
                .unwrap()
                .get::<String>(0)
                .unwrap(),
            "key"
        );
    }
}
