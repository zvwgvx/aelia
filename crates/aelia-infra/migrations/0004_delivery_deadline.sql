ALTER TABLE tasks RENAME TO tasks_previous;
DROP INDEX one_foreground;
CREATE TABLE tasks (
    task_id INTEGER PRIMARY KEY CHECK (task_id > 0),
    decision TEXT NOT NULL UNIQUE,
    deadline INTEGER NOT NULL CHECK (deadline >= 0),
    state TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt >= 0),
    fence INTEGER NOT NULL CHECK (fence >= 0),
    waiting_delivery INTEGER,
    acknowledged_delivery INTEGER,
    CHECK ((state IN ('waiting_delivery', 'expired_delivery')) = (waiting_delivery IS NOT NULL))
) STRICT;
INSERT INTO tasks SELECT * FROM tasks_previous;
DROP TABLE tasks_previous;
CREATE UNIQUE INDEX one_foreground ON tasks(state) WHERE state = 'running';
PRAGMA user_version = 4;
