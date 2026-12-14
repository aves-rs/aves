UPDATE feed_items
SET read_at = CASE WHEN ?2 IS NULL THEN NULL ELSE COALESCE(read_at, ?2) END
WHERE id = ?1
