CREATE TABLE hooks_sources (
    id TEXT PRIMARY KEY NOT NULL,
    display_name TEXT NOT NULL,
    provider TEXT NOT NULL,
    repository TEXT NOT NULL,
    event_filter TEXT NOT NULL,
    enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
    secret_ref TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version BETWEEN 0 AND 4294967295)
);

CREATE TABLE hooks_endpoint (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    address TEXT NOT NULL
);
