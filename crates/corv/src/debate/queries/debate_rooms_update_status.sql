UPDATE debate_rooms SET status = ?2, active = (?2 != 'terminal'), updated_at = ?3 WHERE id = ?1 AND status != 'terminal';
