DELETE FROM feed_items
WHERE html IS NULL AND markdown IS NULL
  AND NOT EXISTS (SELECT 1 FROM feed_snapshot_refs WHERE item_id = feed_items.id)
  AND id NOT IN (SELECT value FROM json_each(?1))
