ALTER TABLE participation ADD COLUMN local_scope_json TEXT;

CREATE TABLE social_interactions (
    event_sequence INTEGER PRIMARY KEY REFERENCES participation(event_sequence),
    scope_json TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    addressed_entity INTEGER NOT NULL CHECK (addressed_entity IN (0, 1)),
    observed_at_ms INTEGER NOT NULL CHECK (observed_at_ms >= 0),
    reciprocal_sequence INTEGER REFERENCES events(sequence),
    CHECK (reciprocal_sequence IS NULL OR reciprocal_sequence < event_sequence)
) STRICT;

CREATE INDEX social_interactions_by_actor
    ON social_interactions(scope_json, actor_id, event_sequence DESC);

CREATE UNIQUE INDEX social_interactions_reciprocal_once
    ON social_interactions(scope_json, actor_id, reciprocal_sequence)
    WHERE reciprocal_sequence IS NOT NULL;

PRAGMA user_version = 32;
