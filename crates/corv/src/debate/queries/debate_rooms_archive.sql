UPDATE debate_rooms SET archived = 1, updated_at = ?2 WHERE id = ?1 AND status = 'terminal';
