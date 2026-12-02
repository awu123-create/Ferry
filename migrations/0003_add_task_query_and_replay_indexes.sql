-- +goose Up
CREATE INDEX tasks_list_created_idx
    ON tasks (created_at DESC, id DESC);

CREATE INDEX tasks_list_status_created_idx
    ON tasks (status, created_at DESC, id DESC);

CREATE INDEX tasks_list_endpoint_created_idx
    ON tasks (endpoint_id, created_at DESC, id DESC);

CREATE INDEX tasks_list_endpoint_status_created_idx
    ON tasks (endpoint_id, status, created_at DESC, id DESC);

CREATE INDEX tasks_dlq_endpoint_completed_idx
    ON tasks (endpoint_id, completed_at ASC, id ASC)
    WHERE status = 'DEAD_LETTER';

CREATE INDEX tasks_dlq_completed_idx
    ON tasks (completed_at ASC, id ASC)
    WHERE status = 'DEAD_LETTER';

-- +goose Down
DROP INDEX IF EXISTS tasks_dlq_completed_idx;
DROP INDEX IF EXISTS tasks_dlq_endpoint_completed_idx;
DROP INDEX IF EXISTS tasks_list_endpoint_status_created_idx;
DROP INDEX IF EXISTS tasks_list_endpoint_created_idx;
DROP INDEX IF EXISTS tasks_list_status_created_idx;
DROP INDEX IF EXISTS tasks_list_created_idx;
