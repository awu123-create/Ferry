-- +goose Up
ALTER TABLE tasks
    ADD COLUMN request_sha256 TEXT;

UPDATE tasks
SET request_sha256 = encode(
        sha256(
            convert_to(
                payload_sha256 || ':' || headers::text || ':' || max_attempts::text || ':' ||
                CASE
                    WHEN next_run_at > created_at THEN to_char(next_run_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
                    ELSE ''
                END,
                'UTF8'
            )
        ),
        'hex'
    )
WHERE request_sha256 IS NULL;

ALTER TABLE tasks
    ALTER COLUMN request_sha256 SET NOT NULL,
    ADD CONSTRAINT tasks_request_sha256_nonempty_chk CHECK (request_sha256 <> '');

-- +goose Down
ALTER TABLE tasks
    DROP COLUMN IF EXISTS request_sha256;
