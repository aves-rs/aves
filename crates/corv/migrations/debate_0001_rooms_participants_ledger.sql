CREATE TABLE debate_rooms (
    id TEXT PRIMARY KEY NOT NULL,
    question TEXT NOT NULL,
    config_json TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'paused', 'terminal')),
    active INTEGER NOT NULL CHECK (active IN (0, 1)),
    terminal_outcome_json TEXT,
    flow_execution_id TEXT,
    node_execution_id TEXT,
    archived INTEGER NOT NULL DEFAULT 0 CHECK (archived IN (0, 1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    CHECK (active = (status != 'terminal')),
    UNIQUE (id, active)
);

CREATE TABLE debate_participants (
    id TEXT PRIMARY KEY NOT NULL,
    room_id TEXT NOT NULL,
    discuss_session_id TEXT NOT NULL,
    label TEXT NOT NULL,
    role_names_json TEXT NOT NULL,
    muted INTEGER NOT NULL DEFAULT 0 CHECK (muted IN (0, 1)),
    spawn_provenance_json TEXT,
    authorized_workspace_root TEXT,
    active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    UNIQUE (room_id, id),
    UNIQUE (room_id, discuss_session_id),
    FOREIGN KEY (room_id, active) REFERENCES debate_rooms (id, active) ON UPDATE CASCADE ON DELETE CASCADE
);

CREATE UNIQUE INDEX debate_one_active_room_per_session
    ON debate_participants (discuss_session_id) WHERE active = 1;

CREATE TABLE debate_ledger (
    room_id TEXT NOT NULL REFERENCES debate_rooms (id) ON DELETE CASCADE,
    sequence INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('speak', 'operator_comment', 'system', 'proposal')),
    author_id TEXT,
    proposal_id TEXT,
    markdown TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (room_id, sequence),
    CHECK ((kind = 'proposal') = (proposal_id IS NOT NULL)),
    FOREIGN KEY (room_id, author_id) REFERENCES debate_participants (room_id, id)
);
