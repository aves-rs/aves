SELECT voter_kind, voter_id, vote FROM debate_votes WHERE room_id = ?1 AND proposal_id = ?2 ORDER BY voter_kind, voter_id;
