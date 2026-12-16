use turso::Row;

use super::database::{FeedsStore, FeedsStoreError};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ItemRow {
    pub(super) id: String,
    pub(super) feed_id: String,
    pub(super) title: Option<String>,
    pub(super) article_url: Option<String>,
    pub(super) published_at: Option<i64>,
    pub(super) first_seen_at: i64,
    pub(super) read_at: Option<i64>,
    pub(super) raw_expired: bool,
    pub(super) html: Option<String>,
    pub(super) markdown: Option<String>,
    pub(super) has_live_raw: bool,
}

fn read_item(row: &Row) -> Result<ItemRow, turso::Error> {
    Ok(ItemRow {
        id: row.get(0)?,
        feed_id: row.get(1)?,
        title: row.get(2)?,
        article_url: row.get(3)?,
        published_at: row.get(4)?,
        first_seen_at: row.get(5)?,
        read_at: row.get(6)?,
        raw_expired: row.get::<i64>(7)? != 0,
        html: row.get(8)?,
        markdown: row.get(9)?,
        has_live_raw: row.get::<i64>(10)? != 0,
    })
}

impl FeedsStore {
    pub(super) async fn list_items(
        &self,
        feed_id: &str,
        offset: u32,
        limit: u32,
    ) -> Result<Vec<ItemRow>, FeedsStoreError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(
                include_str!("queries/items_list.sql"),
                (feed_id, i64::from(limit.min(200)), i64::from(offset)),
            )
            .await?;
        let mut items = Vec::new();
        while let Some(row) = rows.next().await? {
            items.push(read_item(&row)?);
        }
        Ok(items)
    }

    pub(super) async fn get_item_detail(
        &self,
        item_id: &str,
    ) -> Result<Option<(ItemRow, Option<Vec<u8>>, Option<String>, Option<String>)>, FeedsStoreError> {
        let connection = self.connection().await?;
        let mut rows = connection
            .query(include_str!("queries/items_get.sql"), (item_id,))
            .await?;
        match rows.next().await? {
            Some(row) => Ok(Some((read_item(&row)?, row.get(11)?, row.get(12)?, row.get(13)?))),
            None => Ok(None),
        }
    }

    pub(super) async fn mark_read(&self, item_id: &str, now: i64) -> Result<ItemRow, FeedsStoreError> {
        self.mark_item(item_id, Some(now)).await
    }

    pub(super) async fn mark_unread(&self, item_id: &str) -> Result<ItemRow, FeedsStoreError> {
        self.mark_item(item_id, None).await
    }

    async fn mark_item(&self, item_id: &str, read_at: Option<i64>) -> Result<ItemRow, FeedsStoreError> {
        let connection = self.connection().await?;
        if connection
            .execute(include_str!("queries/items_mark.sql"), (item_id, read_at))
            .await?
            == 0
        {
            return Err(FeedsStoreError::NotFound("item"));
        }
        let mut rows = connection
            .query(include_str!("queries/items_get.sql"), (item_id,))
            .await?;
        let row = rows
            .next()
            .await?
            .ok_or(FeedsStoreError::NotFound("item"))?;
        Ok(read_item(&row)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn reads_surviving_raw_and_preserves_explicit_read_clocks() {
        let dir = tempdir().expect("tempdir");
        let store = FeedsStore::open(dir.path()).await.expect("store");
        let conn = store.connection().await.expect("connection");
        conn.execute("INSERT INTO feed_items (id, feed_id, item_key, first_seen_at, html) VALUES ('item', 'feed', 'key', 1, 'html')", ()).await.expect("item");
        conn.execute("INSERT INTO feed_snapshots (id, feed_id, digest, body, fetched_at) VALUES ('old', 'feed', 'old', X'6F6C64', 1), ('new', 'feed', 'new', X'6E6577', 2)", ()).await.expect("snapshots");
        conn.execute("INSERT INTO feed_snapshot_refs (id, item_id, snapshot_id, stored_at) VALUES ('r1', 'item', 'old', 1), ('r2', 'item', 'new', 2)", ()).await.expect("refs");
        assert_eq!(
            store
                .get_item_detail("item")
                .await
                .expect("detail")
                .expect("item")
                .1,
            Some(b"new".to_vec())
        );
        conn.execute("DELETE FROM feed_snapshot_refs WHERE id = 'r1'", ())
            .await
            .expect("expire discovery ref");
        let (item, raw, _, _) = store
            .get_item_detail("item")
            .await
            .expect("detail")
            .expect("item");
        assert!(item.has_live_raw);
        assert_eq!(raw, Some(b"new".to_vec()));
        assert_eq!(item.read_at, None);
        conn.execute(
            "INSERT INTO feed_snapshot_refs (id, item_id, snapshot_id, stored_at) VALUES ('r3', 'item', 'old', 2)",
            (),
        )
        .await
        .expect("tied ref");
        assert_eq!(
            store
                .get_item_detail("item")
                .await
                .expect("detail")
                .expect("item")
                .1,
            Some(b"old".to_vec())
        );
        conn.execute("DELETE FROM feed_snapshot_refs WHERE item_id = 'item'", ())
            .await
            .expect("expire refs");
        let (item, raw, _, _) = store
            .get_item_detail("item")
            .await
            .expect("detail")
            .expect("item");
        assert!(!item.has_live_raw);
        assert_eq!(raw, None);
        assert_eq!(store.mark_read("item", 10).await.expect("read").read_at, Some(10));
        assert_eq!(store.mark_read("item", 20).await.expect("repeat").read_at, Some(10));
        assert_eq!(store.mark_unread("item").await.expect("unread").read_at, None);
        assert_eq!(
            store
                .mark_read("item", 30)
                .await
                .expect("read again")
                .read_at,
            Some(30)
        );
        conn.execute("DELETE FROM feed_items WHERE id = 'item'", ())
            .await
            .expect("purge");
        assert!(matches!(
            store.mark_read("item", 40).await,
            Err(FeedsStoreError::NotFound(_))
        ));
        assert!(matches!(
            store.mark_unread("item").await,
            Err(FeedsStoreError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn list_is_newest_first_and_clamps_limit() {
        let dir = tempdir().expect("tempdir");
        let store = FeedsStore::open(dir.path()).await.expect("store");
        let conn = store.connection().await.expect("connection");
        for n in 0..205_i64 {
            let id = n.to_string();
            conn.execute(
                "INSERT INTO feed_items (id, feed_id, item_key, first_seen_at) VALUES (?1, 'feed', ?1, ?2)",
                (id.as_str(), n),
            )
            .await
            .expect("item");
        }
        let items = store.list_items("feed", 0, u32::MAX).await.expect("list");
        assert_eq!(items.len(), 200);
        assert_eq!(items[0].first_seen_at, 204);
        assert_eq!(items[199].first_seen_at, 5);
        assert_eq!(store.list_items("feed", 200, 10).await.expect("page").len(), 5);
    }
}
