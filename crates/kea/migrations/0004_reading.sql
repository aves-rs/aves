CREATE TABLE reading_accounts (
    id TEXT PRIMARY KEY NOT NULL,
    device TEXT NOT NULL,
    identity TEXT NOT NULL,
    folder TEXT,
    tag TEXT,
    state TEXT NOT NULL,
    UNIQUE (device, identity)
);

CREATE TABLE deliveries (
    id TEXT PRIMARY KEY NOT NULL,
    origin TEXT NOT NULL,
    account_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    source_path TEXT NOT NULL,
    reference TEXT,
    remote_id TEXT,
    document_id TEXT,
    state TEXT NOT NULL,
    failure TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE UNIQUE INDEX deliveries_active_origin_account ON deliveries (origin, account_id)
    WHERE state IN ('uploading', 'upload_failed', 'upload_unknown', 'awaiting_return', 'returning');
CREATE UNIQUE INDEX deliveries_reference ON deliveries (reference) WHERE reference IS NOT NULL;
