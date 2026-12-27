UPDATE deliveries SET state = ?2, remote_id = COALESCE(?3, remote_id), document_id = COALESCE(?4, document_id), failure = ?5, updated_at = ?6 WHERE id = ?1 AND state = ?7
