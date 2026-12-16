ALTER TABLE tasks ADD COLUMN execution_context TEXT
    CHECK (execution_context IS NULL OR json_type(execution_context) = 'object');
CREATE INDEX task_deadlines ON tasks(deadline) WHERE state IN ('queued','running','waiting_delivery','cancelling');
CREATE INDEX task_active_state ON tasks(state) WHERE state IN ('queued','running','waiting_delivery','cancelling');

PRAGMA user_version = 21;
