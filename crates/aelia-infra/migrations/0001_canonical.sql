CREATE TABLE canonical_head (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    entity_id TEXT NOT NULL,
    sequence INTEGER NOT NULL CHECK (sequence >= 0),
    state_revision INTEGER NOT NULL CHECK (state_revision >= 0),
    identity_revision INTEGER NOT NULL CHECK (identity_revision >= 1),
    state_value INTEGER NOT NULL
) STRICT;
CREATE TABLE events (
    sequence INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    schema_version INTEGER NOT NULL CHECK (schema_version = 1),
    kind TEXT NOT NULL,
    source TEXT NOT NULL,
    scope TEXT NOT NULL CHECK (scope = 'local'),
    state_revision INTEGER NOT NULL,
    identity_revision INTEGER NOT NULL,
    base_state_revision INTEGER,
    ingested_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    state_value INTEGER,
    approved_text TEXT
) STRICT;
CREATE TABLE command_results (
    request_key TEXT PRIMARY KEY,
    digest BLOB NOT NULL CHECK (length(digest) = 32),
    sequence INTEGER NOT NULL REFERENCES events(sequence),
    state_revision INTEGER NOT NULL
) STRICT;
CREATE TABLE outbox (
    source_sequence INTEGER NOT NULL REFERENCES events(sequence),
    destination TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    PRIMARY KEY (source_sequence, destination)
) STRICT;
PRAGMA application_id = 1095060545;
PRAGMA user_version = 1;
