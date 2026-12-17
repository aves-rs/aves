DELETE FROM debate_agreements WHERE room_id = ?1 AND voter_kind = ?2 AND voter_id IS ?3
AND (?4 IS NULL OR proposal_id = ?4);
