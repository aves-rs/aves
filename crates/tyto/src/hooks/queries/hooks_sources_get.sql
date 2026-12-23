SELECT id, display_name, provider, repository, event_filter, enabled, secret_ref, version
FROM hooks_sources WHERE id = ?1;
