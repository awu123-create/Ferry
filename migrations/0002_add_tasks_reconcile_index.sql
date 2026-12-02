-- +goose Up
CREATE INDEX tasks_reconcile_idx
    ON tasks (next_run_at ASC, id ASC)
    WHERE status IN ('PENDING', 'RETRYING');

-- +goose Down
DROP INDEX IF EXISTS tasks_reconcile_idx;
