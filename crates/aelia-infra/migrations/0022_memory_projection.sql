CREATE INDEX outbox_destination_status ON outbox(destination,status,next_retry_at,source_sequence);
CREATE INDEX outbox_active ON outbox(status) WHERE status IN ('pending','leased','retryable_failed','uncertain');
ALTER TABLE outbox ADD COLUMN operation_ref TEXT;
CREATE TABLE memory_bindings (
    bank TEXT PRIMARY KEY,
    scope_key TEXT NOT NULL UNIQUE,
    revision INTEGER NOT NULL CHECK (revision>0)
) STRICT;
CREATE TABLE memory_projection_links (
    bank TEXT NOT NULL REFERENCES memory_bindings(bank),
    source_sequence INTEGER NOT NULL REFERENCES events(sequence),
    source_revision INTEGER NOT NULL,
    deletion_generation INTEGER NOT NULL,
    bank_revision INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('current','stale','provider_pending','provider_reconciled','blocked')),
    PRIMARY KEY (bank,source_sequence)
) STRICT;
PRAGMA user_version = 22;
