SELECT id, url, interval_seconds, enabled, full_text, markdown, raw_retention_kind, raw_retention_days, html_retention_kind, html_retention_days, markdown_retention_kind, markdown_retention_days, generation, initialized, next_poll_at, consecutive_failures, backoff_until, last_outcome, etag, last_modified, last_body_digest, created_at, updated_at, title
FROM feeds
WHERE enabled = 1 AND (next_poll_at IS NULL OR next_poll_at <= ?1)
  AND (backoff_until IS NULL OR backoff_until <= ?1)
ORDER BY created_at, id;
