ALTER TABLE goals ADD COLUMN initiator TEXT;
ALTER TABLE goals ADD COLUMN priority INTEGER NOT NULL DEFAULT 0;
ALTER TABLE goals ADD COLUMN deadline_ms INTEGER;
ALTER TABLE goals ADD COLUMN criterion_sequence INTEGER REFERENCES events(sequence);
ALTER TABLE goals ADD COLUMN review_budget INTEGER NOT NULL DEFAULT 0 CHECK (review_budget>=0);
CREATE INDEX goals_due ON goals(deadline_ms) WHERE deadline_ms IS NOT NULL AND state IN ('proposed','active','suspended');
PRAGMA user_version = 24;
