CREATE TABLE participation (
    decision_id TEXT PRIMARY KEY,
    event_sequence INTEGER NOT NULL UNIQUE REFERENCES events(sequence),
    source_key TEXT UNIQUE,
    decision_json TEXT NOT NULL CHECK (json_valid(decision_json)),
    message_json TEXT CHECK (message_json IS NULL OR json_valid(message_json)),
    policy_revision BLOB CHECK (policy_revision IS NULL OR length(policy_revision)=8),
    revisit_at INTEGER,
    closes_defer TEXT UNIQUE REFERENCES participation(decision_id)
) STRICT;
CREATE INDEX participation_due ON participation(revisit_at, event_sequence) WHERE revisit_at IS NOT NULL;

CREATE TABLE controller_control (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    paused INTEGER NOT NULL CHECK (paused IN (0, 1))
) STRICT;
INSERT INTO controller_control VALUES (1, 0);

CREATE TABLE source_checkpoints (
    platform TEXT NOT NULL,
    account TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch>0),
    cursor INTEGER NOT NULL CHECK (cursor>1),
    last_observed_at_ms INTEGER NOT NULL CHECK (last_observed_at_ms>=0),
    policy_revision BLOB NOT NULL CHECK (length(policy_revision)=8),
    PRIMARY KEY (platform, account)
) STRICT;

CREATE TABLE source_terminals (
    platform TEXT NOT NULL,
    account TEXT NOT NULL,
    epoch INTEGER NOT NULL CHECK (epoch>0),
    cursor INTEGER NOT NULL CHECK (cursor>1),
    last_observed_at_ms INTEGER NOT NULL CHECK (last_observed_at_ms>=0),
    volatile INTEGER NOT NULL CHECK (volatile IN (0, 1)),
    decision_sequence INTEGER REFERENCES events(sequence),
    PRIMARY KEY (platform, account, epoch, cursor)
) STRICT;
CREATE INDEX source_terminals_cursor ON source_terminals(platform, account, cursor, epoch DESC);

PRAGMA user_version = 17;
