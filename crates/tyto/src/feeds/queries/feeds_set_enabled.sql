UPDATE feeds SET enabled = ?2, next_poll_at = ?3, updated_at = ?4,
    generation = generation + 1 WHERE id = ?1;
