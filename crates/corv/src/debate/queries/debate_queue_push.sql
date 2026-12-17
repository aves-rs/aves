INSERT INTO debate_queue (room_id, position, participant_id, raised_at) SELECT ?1, COALESCE(MAX(position), 0) + 1, ?2, ?3 FROM debate_queue WHERE room_id = ?1;
