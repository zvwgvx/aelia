CREATE TABLE local_presentations (
    delivery_id INTEGER PRIMARY KEY REFERENCES events(sequence),
    decision_id TEXT NOT NULL UNIQUE REFERENCES participation(decision_id),
    task_id INTEGER NOT NULL UNIQUE REFERENCES tasks(task_id),
    attempt INTEGER NOT NULL CHECK (attempt>0),
    fence INTEGER NOT NULL CHECK (fence>0),
    terminal_session INTEGER NOT NULL CHECK (terminal_session>=0),
    deadline INTEGER NOT NULL CHECK (deadline>0),
    output_digest BLOB NOT NULL CHECK (length(output_digest)=32),
    state TEXT NOT NULL CHECK (state IN ('pending','dispatched','acknowledged','cancelled','uncertain')),
    dispatch_sequence INTEGER UNIQUE REFERENCES events(sequence),
    receipt_sequence INTEGER UNIQUE REFERENCES events(sequence),
    experience_sequence INTEGER UNIQUE REFERENCES events(sequence),
    CHECK (experience_sequence IS NULL OR (state='acknowledged' AND experience_sequence>receipt_sequence)),
    CHECK ((state IN ('pending','cancelled')) = (dispatch_sequence IS NULL)),
    CHECK ((state='acknowledged') = (receipt_sequence IS NOT NULL)),
    CHECK (dispatch_sequence>delivery_id),
    CHECK (receipt_sequence>dispatch_sequence)
) STRICT;
CREATE INDEX local_presentations_active ON local_presentations(state, deadline, delivery_id)
    WHERE state IN ('pending','dispatched');

PRAGMA user_version = 31;
