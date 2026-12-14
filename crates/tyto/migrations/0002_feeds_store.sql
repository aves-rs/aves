CREATE TABLE feeds (
    id TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    interval_seconds INTEGER NOT NULL,
    enabled INTEGER NOT NULL,
    full_text INTEGER NOT NULL,
    markdown INTEGER NOT NULL,
    raw_retention_kind TEXT NOT NULL,
    raw_retention_days INTEGER,
    html_retention_kind TEXT NOT NULL,
    html_retention_days INTEGER,
    markdown_retention_kind TEXT NOT NULL,
    markdown_retention_days INTEGER,
    generation INTEGER NOT NULL DEFAULT 0,
    initialized INTEGER NOT NULL DEFAULT 0,
    next_poll_at INTEGER,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    backoff_until INTEGER,
    last_outcome TEXT,
    etag TEXT,
    last_modified TEXT,
    last_body_digest TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE feed_items (
    id TEXT PRIMARY KEY,
    feed_id TEXT NOT NULL,
    item_key TEXT NOT NULL,
    title TEXT,
    article_url TEXT,
    published_at INTEGER,
    first_seen_at INTEGER NOT NULL,
    read_at INTEGER,
    raw_expired INTEGER NOT NULL DEFAULT 0,
    html TEXT,
    html_stored_at INTEGER,
    markdown TEXT,
    markdown_stored_at INTEGER,
    UNIQUE (feed_id, item_key)
);
CREATE INDEX feed_items_feed_first_seen ON feed_items(feed_id, first_seen_at);

CREATE TABLE feed_snapshots (
    id TEXT PRIMARY KEY,
    feed_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    body BLOB NOT NULL,
    fetched_at INTEGER NOT NULL,
    ever_referenced INTEGER NOT NULL DEFAULT 0,
    UNIQUE (feed_id, digest)
);

CREATE TABLE feed_snapshot_refs (
    id TEXT PRIMARY KEY,
    item_id TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    stored_at INTEGER NOT NULL,
    UNIQUE (item_id, snapshot_id)
);

CREATE TABLE feed_seen_keys (
    feed_id TEXT NOT NULL,
    item_key TEXT NOT NULL,
    first_seen_at INTEGER NOT NULL,
    PRIMARY KEY (feed_id, item_key)
);
