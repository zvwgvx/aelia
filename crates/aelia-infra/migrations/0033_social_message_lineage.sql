CREATE INDEX participation_message_changes ON participation(
    json_extract(message_json,'$.message_id'),event_sequence
) WHERE json_extract(message_json,'$.operation') IN ('Edit','Delete');

PRAGMA user_version = 33;
