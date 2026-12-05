INSERT INTO discuss_identity_bindings
    (issuer, subject, discuss_session_id, agent_provider, agent_name, node_execution_id, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (issuer, subject) DO UPDATE SET
    agent_provider = CASE WHEN discuss_identity_bindings.discuss_session_id = excluded.discuss_session_id
                          THEN COALESCE(discuss_identity_bindings.agent_provider, excluded.agent_provider)
                          ELSE discuss_identity_bindings.agent_provider END,
    ambiguous = CASE WHEN discuss_identity_bindings.discuss_session_id <> excluded.discuss_session_id
                     THEN 1 ELSE discuss_identity_bindings.ambiguous END;
