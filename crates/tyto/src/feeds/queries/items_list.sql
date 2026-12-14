SELECT i.id, i.feed_id, i.title, i.article_url, i.published_at,
       i.first_seen_at, i.read_at, i.raw_expired, i.html, i.markdown,
       EXISTS (SELECT 1 FROM feed_snapshot_refs r JOIN feed_snapshots s ON s.id = r.snapshot_id WHERE r.item_id = i.id)
FROM feed_items i
WHERE i.feed_id = ?1
ORDER BY i.first_seen_at DESC, i.id DESC
LIMIT ?2 OFFSET ?3
