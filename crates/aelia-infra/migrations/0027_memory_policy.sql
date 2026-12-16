ALTER TABLE memory_bindings ADD COLUMN policy_fingerprint TEXT CHECK(length(policy_fingerprint)=64);
CREATE TABLE memory_model_refreshes (
    bank TEXT NOT NULL REFERENCES memory_bindings(bank),
    model TEXT NOT NULL,
    bank_revision INTEGER NOT NULL CHECK(bank_revision>0),
    state TEXT NOT NULL CHECK(state IN ('submitting','pending','succeeded','failed','uncertain','stale')),
    operation_ref TEXT,
    last_started_ms INTEGER NOT NULL CHECK(last_started_ms>=0),
    updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms>=0),
    refresh_count INTEGER NOT NULL CHECK(refresh_count>0),
    PRIMARY KEY(bank, model)
) STRICT;
PRAGMA user_version = 27;
