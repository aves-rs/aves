SELECT s.id, s.feed_id, s.fetched_at, s.ever_referenced,
       f.raw_retention_kind, f.raw_retention_days
FROM feed_snapshots s JOIN feeds f ON f.id = s.feed_id
WHERE NOT EXISTS (SELECT 1 FROM feed_snapshot_refs r WHERE r.snapshot_id = s.id)
  AND (s.ever_referenced != 0 OR f.raw_retention_kind != 'forever')
ORDER BY s.id
