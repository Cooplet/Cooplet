CREATE TABLE archive_sources (
    source_id     TEXT PRIMARY KEY,
    kind          TEXT NOT NULL CHECK (kind IN ('node', 'hub')),
    endpoint      TEXT NOT NULL,
    last_seq      INTEGER NOT NULL DEFAULT 0,
    gap_count     INTEGER NOT NULL DEFAULT 0,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE archive_events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id     TEXT NOT NULL REFERENCES archive_sources(source_id),
    seq           INTEGER NOT NULL,
    event_id      TEXT NOT NULL,
    kind          TEXT NOT NULL,
    aggregate_id  TEXT NOT NULL,
    actor_id      TEXT,
    created_at_ms INTEGER NOT NULL,
    payload_json  TEXT NOT NULL,
    UNIQUE (source_id, seq)
);
CREATE INDEX idx_archive_source_kind_time ON archive_events(source_id, kind, created_at_ms);
CREATE INDEX idx_archive_aggregate_time ON archive_events(aggregate_id, created_at_ms);
CREATE INDEX idx_archive_actor_time ON archive_events(actor_id, created_at_ms) WHERE actor_id IS NOT NULL;

CREATE TABLE archive_gaps (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id      TEXT NOT NULL REFERENCES archive_sources(source_id),
    from_seq       INTEGER NOT NULL,
    to_seq         INTEGER NOT NULL,
    detected_at_ms INTEGER NOT NULL,
    reason         TEXT NOT NULL
);
