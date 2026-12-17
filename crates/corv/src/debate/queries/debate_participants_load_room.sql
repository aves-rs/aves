SELECT id, room_id, discuss_session_id, label, role_names_json, muted, spawn_provenance_json, authorized_workspace_root FROM debate_participants WHERE room_id = ?1 ORDER BY id;
