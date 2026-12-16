ALTER TABLE events ADD COLUMN portable_source_id TEXT;
ALTER TABLE events ADD COLUMN portable_source_revision INTEGER CHECK (portable_source_revision > 0);
ALTER TABLE events ADD COLUMN portable_origin_sequence INTEGER CHECK (portable_origin_sequence > 0);
ALTER TABLE events ADD COLUMN portable_origin_lineage TEXT CHECK (length(portable_origin_lineage)=32);
CREATE UNIQUE INDEX portable_source_identity ON events(portable_source_id) WHERE portable_source_id IS NOT NULL;
CREATE TABLE memory_export_authority (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    lineage TEXT NOT NULL CHECK (length(lineage)=32)
) STRICT;
INSERT INTO memory_export_authority VALUES(1,lower(hex(randomblob(16))));
PRAGMA user_version = 25;
