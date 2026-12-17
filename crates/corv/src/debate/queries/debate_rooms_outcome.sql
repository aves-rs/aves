UPDATE debate_rooms SET status = 'terminal', active = 0, terminal_outcome_json = ?2, updated_at = ?3 WHERE id = ?1 AND status != 'terminal';
