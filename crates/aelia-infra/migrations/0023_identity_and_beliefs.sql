CREATE TABLE persona_fields (
    field TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    identity_revision INTEGER NOT NULL REFERENCES identity_revisions(revision)
) STRICT;
CREATE TABLE persona_field_changes (
    identity_revision INTEGER PRIMARY KEY REFERENCES identity_revisions(revision),
    field TEXT NOT NULL,
    value TEXT,
    observed_at_ms INTEGER NOT NULL,
    evidence_sequence INTEGER REFERENCES events(sequence),
    rollback_to INTEGER REFERENCES identity_revisions(revision)
) STRICT;
CREATE INDEX persona_field_window ON persona_field_changes(field, observed_at_ms);

CREATE TABLE adopted_beliefs (
    belief_id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK (revision > 0),
    bank TEXT NOT NULL REFERENCES memory_bindings(bank),
    bank_revision INTEGER NOT NULL CHECK (bank_revision > 0),
    claim TEXT NOT NULL,
    evidence_json TEXT NOT NULL CHECK (json_type(evidence_json)='array'),
    event_sequence INTEGER NOT NULL REFERENCES events(sequence)
) STRICT;
PRAGMA user_version = 23;
