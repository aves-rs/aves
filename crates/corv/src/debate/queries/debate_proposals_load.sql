SELECT id, room_id, author_id, title, answer, supporting_markdown, live, created_at, updated_at
FROM debate_proposals WHERE room_id = ?1 ORDER BY created_at, id;
