CREATE TEMP TABLE admission_records (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    total INTEGER NOT NULL CHECK (total >= 0)
) STRICT;
INSERT INTO admission_records SELECT 1,
    (SELECT count(*) FROM main.events) +
    (SELECT count(*) FROM main.command_results) +
    (SELECT count(*) FROM main.source_terminals) +
    (SELECT count(*) FROM main.outbox) +
    (SELECT count(*) FROM main.memory_model_refreshes) +
    (SELECT count(*) FROM main.adopted_beliefs) +
    (SELECT count(*) FROM main.belief_revisions) +
    (SELECT count(*) FROM main.local_presentations) +
    (SELECT count(*) FROM main.social_interactions);

CREATE TEMP TRIGGER admission_events_insert AFTER INSERT ON main.events
BEGIN UPDATE admission_records SET total = total + 1; END;
CREATE TEMP TRIGGER admission_events_delete AFTER DELETE ON main.events
BEGIN UPDATE admission_records SET total = total - 1; END;
CREATE TEMP TRIGGER admission_receipts_insert AFTER INSERT ON main.command_results
BEGIN UPDATE admission_records SET total = total + 1; END;
CREATE TEMP TRIGGER admission_receipts_delete AFTER DELETE ON main.command_results
BEGIN UPDATE admission_records SET total = total - 1; END;
CREATE TEMP TRIGGER admission_source_terminals_insert AFTER INSERT ON main.source_terminals
BEGIN UPDATE admission_records SET total = total + 1; END;
CREATE TEMP TRIGGER admission_source_terminals_delete AFTER DELETE ON main.source_terminals
BEGIN UPDATE admission_records SET total = total - 1; END;
CREATE TEMP TRIGGER admission_outbox_insert AFTER INSERT ON main.outbox
BEGIN UPDATE admission_records SET total = total + 1; END;
CREATE TEMP TRIGGER admission_outbox_delete AFTER DELETE ON main.outbox
BEGIN UPDATE admission_records SET total = total - 1; END;
CREATE TEMP TRIGGER admission_model_refreshes_insert AFTER INSERT ON main.memory_model_refreshes
BEGIN UPDATE admission_records SET total = total + 1; END;
CREATE TEMP TRIGGER admission_model_refreshes_delete AFTER DELETE ON main.memory_model_refreshes
BEGIN UPDATE admission_records SET total = total - 1; END;
CREATE TEMP TRIGGER admission_beliefs_insert AFTER INSERT ON main.adopted_beliefs
BEGIN UPDATE admission_records SET total = total + 1; END;
CREATE TEMP TRIGGER admission_beliefs_delete AFTER DELETE ON main.adopted_beliefs
BEGIN UPDATE admission_records SET total = total - 1; END;
CREATE TEMP TRIGGER admission_belief_revisions_insert AFTER INSERT ON main.belief_revisions
BEGIN UPDATE admission_records SET total = total + 1; END;
CREATE TEMP TRIGGER admission_belief_revisions_delete AFTER DELETE ON main.belief_revisions
BEGIN UPDATE admission_records SET total = total - 1; END;
CREATE TEMP TRIGGER admission_presentations_insert AFTER INSERT ON main.local_presentations
BEGIN UPDATE admission_records SET total = total + 1; END;
CREATE TEMP TRIGGER admission_presentations_delete AFTER DELETE ON main.local_presentations
BEGIN UPDATE admission_records SET total = total - 1; END;
CREATE TEMP TRIGGER admission_social_insert AFTER INSERT ON main.social_interactions
BEGIN UPDATE admission_records SET total = total + 1; END;
CREATE TEMP TRIGGER admission_social_delete AFTER DELETE ON main.social_interactions
BEGIN UPDATE admission_records SET total = total - 1; END;
