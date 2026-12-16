CREATE TABLE platform_deliveries (
    delivery_id INTEGER PRIMARY KEY,
    response_id INTEGER NOT NULL UNIQUE,
    decision_id TEXT NOT NULL UNIQUE REFERENCES participation(decision_id),
    task_id INTEGER NOT NULL UNIQUE REFERENCES tasks(task_id),
    attempt INTEGER NOT NULL CHECK (attempt>0),
    fence INTEGER NOT NULL CHECK (fence>0),
    policy_revision BLOB NOT NULL CHECK (length(policy_revision)=8),
    deadline INTEGER NOT NULL CHECK (deadline>=0),
    state TEXT NOT NULL CHECK (state IN ('pending','dispatched','acknowledged','failed','cancelled','uncertain')),
    external_id TEXT,
    intent_sequence INTEGER NOT NULL UNIQUE REFERENCES events(sequence)
) STRICT;
CREATE INDEX platform_delivery_active ON platform_deliveries(state) WHERE state IN ('pending','dispatched');

PRAGMA user_version = 18;
