-- +goose Up
CREATE INDEX outbox_task_id_idx
    ON outbox (task_id);

-- +goose Down
DROP INDEX IF EXISTS outbox_task_id_idx;
