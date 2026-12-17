SELECT id FROM debate_participants WHERE discuss_session_id = ?1 AND active = 1 LIMIT 1;
