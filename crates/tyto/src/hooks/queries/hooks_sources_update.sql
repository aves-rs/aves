UPDATE hooks_sources SET display_name = ?2, provider = ?3, repository = ?4,
    event_filter = ?5, enabled = ?6, secret_ref = ?7, version = ?8
WHERE id = ?1;
