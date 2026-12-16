CREATE TABLE belief_revisions (
    belief_id TEXT NOT NULL REFERENCES adopted_beliefs(belief_id),
    revision INTEGER NOT NULL CHECK (revision > 0),
    event_sequence INTEGER NOT NULL UNIQUE REFERENCES events(sequence),
    bank_revision INTEGER NOT NULL CHECK (bank_revision > 0),
    status TEXT NOT NULL CHECK (status IN ('adopted','contested','retracted')),
    proposition TEXT,
    evidence_json TEXT NOT NULL CHECK (json_type(evidence_json)='array'),
    contradicting_json TEXT NOT NULL CHECK (json_type(contradicting_json)='array'),
    metadata_json TEXT NOT NULL CHECK (json_type(metadata_json)='object'),
    PRIMARY KEY (belief_id, revision),
    CHECK (proposition IS NULL OR (length(proposition)>0 AND status<>'retracted'))
) STRICT;
INSERT INTO belief_revisions
    (belief_id,revision,event_sequence,bank_revision,status,proposition,evidence_json,contradicting_json,metadata_json)
    SELECT belief_id,revision,event_sequence,bank_revision,'adopted',
        NULLIF(claim,''),evidence_json,'[]','{"reason":"legacy","reviewed_at_ms":null,"valid_from_ms":null,"valid_to_ms":null,"confidence":"unknown","confidence_method":null}'
    FROM adopted_beliefs;
PRAGMA user_version = 29;
