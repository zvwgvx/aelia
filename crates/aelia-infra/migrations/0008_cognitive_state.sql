-- Task 7: adopted cognitive state (StateKernel-min).
--
-- cognitive_state holds the single adopted snapshot (singleton row).
-- Revision starts at 0 with the neutral default; each StateKernel
-- adoption compare-and-swaps revision = expected + 1 and appends a
-- 'state.adopted' journal event in the same transaction as the canonical
-- sequence bump. Identity revision is never written by this table.
--
-- Payload encoding is JSON in cognitive_state.payload (attention focus +
-- salience map, affect axes, scheduler bookkeeping, updated_at). The
-- explicit columns mirror the hot fields so a reader can sanity-check
-- revision/updated_at without parsing JSON.

CREATE TABLE cognitive_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    revision INTEGER NOT NULL CHECK (revision >= 0),
    updated_at INTEGER NOT NULL CHECK (updated_at >= 0),
    payload TEXT NOT NULL CHECK (json_valid(payload))
) STRICT;

INSERT INTO cognitive_state VALUES (
    1,
    0,
    0,
    '{"attention":{"focus_topic":null,"salience":{}},"affect":{"valence":0.0,"arousal":0.0},"scheduler":{"last_formed_at":null,"quota_remaining":0,"depth":0},"updated_at":0}'
);

PRAGMA user_version = 8;
