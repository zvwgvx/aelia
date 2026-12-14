CREATE TABLE goals (
    goal_id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL CHECK (revision > 0),
    state TEXT NOT NULL,
    evidence INTEGER REFERENCES events(sequence),
    sequence INTEGER NOT NULL REFERENCES events(sequence),
    CHECK ((state = 'achieved') = (evidence IS NOT NULL))
) STRICT;
PRAGMA user_version = 5;
