CREATE TABLE debate_proposals (
    room_id TEXT NOT NULL REFERENCES debate_rooms (id) ON DELETE CASCADE,
    id TEXT NOT NULL,
    author_id TEXT NOT NULL,
    title TEXT NOT NULL,
    answer TEXT NOT NULL,
    supporting_markdown TEXT NOT NULL,
    live INTEGER NOT NULL DEFAULT 1 CHECK (live IN (0, 1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (room_id, id),
    FOREIGN KEY (room_id, author_id) REFERENCES debate_participants (room_id, id)
);

CREATE TABLE debate_agreements (
    room_id TEXT NOT NULL REFERENCES debate_rooms (id) ON DELETE CASCADE,
    voter_kind TEXT NOT NULL CHECK (voter_kind IN ('user', 'participant')),
    voter_id TEXT,
    proposal_id TEXT NOT NULL,
    CHECK ((voter_kind = 'user' AND voter_id IS NULL) OR
           (voter_kind = 'participant' AND voter_id IS NOT NULL)),
    FOREIGN KEY (room_id, voter_id) REFERENCES debate_participants (room_id, id) ON DELETE CASCADE,
    FOREIGN KEY (room_id, proposal_id) REFERENCES debate_proposals (room_id, id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX debate_agreements_user ON debate_agreements (room_id) WHERE voter_kind = 'user';
CREATE UNIQUE INDEX debate_agreements_participant ON debate_agreements (room_id, voter_id)
    WHERE voter_kind = 'participant';

CREATE TABLE debate_votes (
    room_id TEXT NOT NULL REFERENCES debate_rooms (id) ON DELETE CASCADE,
    proposal_id TEXT NOT NULL,
    voter_kind TEXT NOT NULL CHECK (voter_kind IN ('user', 'participant')),
    voter_id TEXT,
    vote TEXT NOT NULL CHECK (vote IN ('agree', 'disagree')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    CHECK ((voter_kind = 'user' AND voter_id IS NULL) OR
           (voter_kind = 'participant' AND voter_id IS NOT NULL)),
    FOREIGN KEY (room_id, voter_id) REFERENCES debate_participants (room_id, id) ON DELETE CASCADE,
    FOREIGN KEY (room_id, proposal_id) REFERENCES debate_proposals (room_id, id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX debate_votes_user ON debate_votes (room_id, proposal_id) WHERE voter_kind = 'user';
CREATE UNIQUE INDEX debate_votes_participant ON debate_votes (room_id, proposal_id, voter_id)
    WHERE voter_kind = 'participant';

CREATE TABLE debate_cursors (
    room_id TEXT NOT NULL,
    participant_id TEXT NOT NULL,
    last_read_sequence INTEGER NOT NULL,
    PRIMARY KEY (room_id, participant_id),
    FOREIGN KEY (room_id, participant_id) REFERENCES debate_participants (room_id, id) ON DELETE CASCADE
);

CREATE TABLE debate_queue (
    room_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    participant_id TEXT NOT NULL,
    raised_at INTEGER NOT NULL,
    PRIMARY KEY (room_id, position),
    UNIQUE (room_id, participant_id),
    FOREIGN KEY (room_id, participant_id) REFERENCES debate_participants (room_id, id) ON DELETE CASCADE
);

CREATE TABLE debate_mic (
    room_id TEXT PRIMARY KEY NOT NULL REFERENCES debate_rooms (id) ON DELETE CASCADE,
    holder_id TEXT,
    granted_at INTEGER,
    window_seconds INTEGER NOT NULL,
    interrupted_grant INTEGER NOT NULL DEFAULT 0 CHECK (interrupted_grant IN (0, 1)),
    FOREIGN KEY (room_id, holder_id) REFERENCES debate_participants (room_id, id)
);
