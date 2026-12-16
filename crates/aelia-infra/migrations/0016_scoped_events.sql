ALTER TABLE events ADD COLUMN visibility TEXT NOT NULL DEFAULT 'local';
ALTER TABLE events ADD COLUMN conversation_platform TEXT;
ALTER TABLE events ADD COLUMN conversation_account TEXT;
ALTER TABLE events ADD COLUMN conversation_kind TEXT;
ALTER TABLE events ADD COLUMN conversation_id TEXT;
ALTER TABLE events ADD COLUMN conversation_thread TEXT;
ALTER TABLE events ADD COLUMN task_attempt_ref TEXT;
ALTER TABLE events ADD COLUMN source_event_id TEXT;
ALTER TABLE events ADD COLUMN ingested_at_ms INTEGER;
ALTER TABLE events ADD COLUMN fingerprint_version INTEGER NOT NULL DEFAULT 1;
ALTER TABLE events ADD COLUMN content_history INTEGER NOT NULL DEFAULT 0 CHECK (content_history IN (0, 1));

UPDATE events SET ingested_at_ms = CAST(round(unixepoch(ingested_at, 'subsec') * 1000) AS INTEGER);
UPDATE events SET content_history = 1
WHERE approved_text IS NOT NULL OR kind = 'experience.recorded'
   OR (payload_json IS NOT NULL AND (state_value IS NULL OR kind <> 'state.changed'))
   OR sequence IN (SELECT source_sequence FROM suppressions);
UPDATE events SET payload_json = NULL
WHERE approved_text IS NOT NULL OR sequence IN (SELECT source_sequence FROM suppressions);

CREATE TABLE source_event_results (
    source_key BLOB PRIMARY KEY CHECK (length(source_key) = 32),
    fingerprint BLOB NOT NULL CHECK (length(fingerprint) = 32),
    sequence INTEGER NOT NULL REFERENCES events(sequence)
) STRICT;

PRAGMA user_version = 16;
