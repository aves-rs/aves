DELETE FROM feed_snapshot_refs WHERE item_id IN (SELECT id FROM feed_items WHERE feed_id = ?1) OR snapshot_id IN (SELECT id FROM feed_snapshots WHERE feed_id = ?1);
DELETE FROM feed_items WHERE feed_id = ?1;
DELETE FROM feed_snapshots WHERE feed_id = ?1;
DELETE FROM feed_seen_keys WHERE feed_id = ?1;
DELETE FROM feeds WHERE id = ?1;
