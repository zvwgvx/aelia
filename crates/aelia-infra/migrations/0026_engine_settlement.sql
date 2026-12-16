CREATE TABLE engine_attempt_usage (
    task_id INTEGER NOT NULL REFERENCES tasks(task_id),
    attempt_id INTEGER NOT NULL CHECK(attempt_id>0),
    fence INTEGER NOT NULL CHECK(fence>0),
    total_tokens INTEGER CHECK(total_tokens >= 0),
    settled_at_ms INTEGER NOT NULL CHECK(settled_at_ms >= 0),
    PRIMARY KEY (task_id, attempt_id)
) STRICT;
PRAGMA user_version = 26;
