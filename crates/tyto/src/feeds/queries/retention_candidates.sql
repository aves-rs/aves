SELECT i.id, i.feed_id, i.read_at, i.raw_expired, i.html_stored_at, i.markdown_stored_at,
       f.raw_retention_kind, f.raw_retention_days, f.html_retention_kind, f.html_retention_days,
       f.markdown_retention_kind, f.markdown_retention_days,
       r.id, r.stored_at
FROM feed_items i JOIN feeds f ON f.id = i.feed_id
LEFT JOIN feed_snapshot_refs r ON r.item_id = i.id
    AND (f.raw_retention_kind = 'after_storage'
         OR (f.raw_retention_kind = 'after_mark_read' AND i.read_at IS NOT NULL))
WHERE (r.id IS NOT NULL)
   OR (i.html_stored_at IS NOT NULL AND
       (f.html_retention_kind = 'after_storage' OR
        (f.html_retention_kind = 'after_mark_read' AND i.read_at IS NOT NULL)))
   OR (i.markdown_stored_at IS NOT NULL AND
       (f.markdown_retention_kind = 'after_storage' OR
        (f.markdown_retention_kind = 'after_mark_read' AND i.read_at IS NOT NULL)))
ORDER BY i.id, r.id
