-- Task 3: full event envelope + shared outbox schema.
-- Existing columns keep their names and meaning; new columns are nullable or
-- defaulted so legacy rows and the other storage modules
-- (tasks/goals/identity/retention) keep working unchanged.
--
-- events: entity_id, task_ref, context_ref, occurred_at, observed_at,
-- ingested_at (existing), source_kind, actor_type, actor_id,
-- correlation_id, causation_id, provenance_ref, verification,
-- retention_class, memory_eligible, payload_json.
-- command_results: identity_revision (resulting revision of the commit),
-- outbox jobs now carry the shared OutboxJobSpec columns.

ALTER TABLE events ADD COLUMN entity_id TEXT;
ALTER TABLE events ADD COLUMN task_ref TEXT;
ALTER TABLE events ADD COLUMN context_ref TEXT;
ALTER TABLE events ADD COLUMN occurred_at INTEGER;
ALTER TABLE events ADD COLUMN observed_at INTEGER;
ALTER TABLE events ADD COLUMN source_kind TEXT;
ALTER TABLE events ADD COLUMN actor_type TEXT;
ALTER TABLE events ADD COLUMN actor_id TEXT;
ALTER TABLE events ADD COLUMN correlation_id TEXT;
ALTER TABLE events ADD COLUMN causation_id TEXT;
ALTER TABLE events ADD COLUMN provenance_ref TEXT;
ALTER TABLE events ADD COLUMN verification TEXT;
ALTER TABLE events ADD COLUMN retention_class TEXT NOT NULL DEFAULT 'journal'
    CHECK (retention_class IN ('transient', 'journal', 'index_eligible'));
ALTER TABLE events ADD COLUMN memory_eligible INTEGER NOT NULL DEFAULT 0
    CHECK (memory_eligible IN (0, 1));
ALTER TABLE events ADD COLUMN payload_json TEXT;

UPDATE events SET entity_id = (SELECT entity_id FROM canonical_head WHERE singleton = 1)
WHERE entity_id IS NULL;
UPDATE events SET retention_class = 'index_eligible', memory_eligible = 1
WHERE kind = 'experience.recorded' AND approved_text IS NOT NULL;

ALTER TABLE command_results ADD COLUMN identity_revision INTEGER NOT NULL DEFAULT 1;
UPDATE command_results
SET identity_revision = (SELECT identity_revision FROM events e
                         WHERE e.sequence = command_results.sequence);

ALTER TABLE outbox ADD COLUMN attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0);
ALTER TABLE outbox ADD COLUMN lease_token TEXT;
ALTER TABLE outbox ADD COLUMN lease_expires_at INTEGER;
ALTER TABLE outbox ADD COLUMN next_retry_at INTEGER;
ALTER TABLE outbox ADD COLUMN last_error_class TEXT;
ALTER TABLE outbox ADD COLUMN source_revision INTEGER NOT NULL DEFAULT 0 CHECK (source_revision >= 0);
ALTER TABLE outbox ADD COLUMN deletion_generation INTEGER NOT NULL DEFAULT 0 CHECK (deletion_generation >= 0);
ALTER TABLE outbox ADD COLUMN scope_revision INTEGER NOT NULL DEFAULT 0 CHECK (scope_revision >= 0);
ALTER TABLE outbox ADD COLUMN bank_revision INTEGER NOT NULL DEFAULT 0 CHECK (bank_revision >= 0);
ALTER TABLE outbox ADD COLUMN config_revision INTEGER NOT NULL DEFAULT 0 CHECK (config_revision >= 0);
ALTER TABLE outbox ADD COLUMN idempotency_key TEXT;
UPDATE outbox SET source_revision = (SELECT state_revision FROM events e
                                     WHERE e.sequence = outbox.source_sequence)
WHERE source_revision = 0;
UPDATE outbox SET idempotency_key = destination WHERE idempotency_key IS NULL;

PRAGMA user_version = 7;
