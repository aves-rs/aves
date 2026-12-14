UPDATE feeds SET next_poll_at = ?3, consecutive_failures = ?4, backoff_until = ?5,
    last_outcome = ?6, etag = ?7, last_modified = ?8,
    initialized = CASE WHEN ?9 = 1 THEN 1 ELSE initialized END
WHERE id = ?1 AND generation = ?2;
