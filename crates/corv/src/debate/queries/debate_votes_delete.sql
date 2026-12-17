DELETE FROM debate_votes WHERE room_id = ?1 AND voter_kind = ?2 AND voter_id IS ?3
AND (proposal_id = ?4 OR (?5 = 1 AND vote = 'agree'));
