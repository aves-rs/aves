SELECT room_id, sequence, kind, author_id, markdown, created_at, proposal_id FROM debate_ledger WHERE room_id = ?1 AND sequence > ?2 ORDER BY sequence;
