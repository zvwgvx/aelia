ALTER TABLE events ADD COLUMN evidence_refs_json TEXT
    CHECK (evidence_refs_json IS NULL OR json_type(evidence_refs_json) = 'array');

PRAGMA user_version = 20;
