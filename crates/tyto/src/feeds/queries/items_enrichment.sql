UPDATE feed_items
SET html_stored_at = CASE WHEN html IS NULL AND ?4 IS NOT NULL THEN ?6 ELSE html_stored_at END,
    html = COALESCE(html, ?4),
    markdown_stored_at = CASE WHEN markdown IS NULL AND ?5 IS NOT NULL THEN ?6 ELSE markdown_stored_at END,
    markdown = COALESCE(markdown, ?5)
WHERE id = ?1 AND feed_id = ?2
  AND EXISTS (SELECT 1 FROM feeds WHERE id = ?2 AND generation = ?3)
