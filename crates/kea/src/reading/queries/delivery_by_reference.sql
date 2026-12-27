SELECT id, origin, account_id, kind, source_path, reference, remote_id, document_id, state, failure, created_at, updated_at FROM deliveries WHERE reference = ?1
