CREATE TABLE suppressions (
    source_sequence INTEGER PRIMARY KEY REFERENCES events(sequence),
    deletion_generation INTEGER NOT NULL UNIQUE CHECK (deletion_generation > 0)
) STRICT;
PRAGMA user_version = 3;
