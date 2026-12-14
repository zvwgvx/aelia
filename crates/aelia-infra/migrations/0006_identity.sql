CREATE TABLE identity_revisions (
    revision INTEGER PRIMARY KEY CHECK (revision > 0),
    tone TEXT NOT NULL CHECK (tone IN ('neutral', 'warm', 'formal')),
    changed_at INTEGER,
    evidence INTEGER REFERENCES events(sequence),
    CHECK ((revision = 1 AND changed_at IS NULL AND evidence IS NULL) OR (revision > 1 AND changed_at IS NOT NULL AND evidence IS NOT NULL))
) STRICT;
INSERT INTO identity_revisions VALUES (1, 'neutral', NULL, NULL);
PRAGMA user_version = 6;
