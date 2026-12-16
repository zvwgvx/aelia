ALTER TABLE outbox ADD COLUMN enqueued_at_ms INTEGER CHECK (enqueued_at_ms>=0);
ALTER TABLE outbox ADD COLUMN observed_indexed_at_ms INTEGER CHECK (observed_indexed_at_ms>=0);

CREATE TRIGGER memory_retain_enqueued AFTER INSERT ON outbox
WHEN NEW.destination='memory' AND NEW.enqueued_at_ms IS NULL
BEGIN
    UPDATE outbox SET enqueued_at_ms=CAST(round(unixepoch('subsec')*1000) AS INTEGER)
    WHERE source_sequence=NEW.source_sequence AND destination=NEW.destination;
END;

PRAGMA user_version = 30;
