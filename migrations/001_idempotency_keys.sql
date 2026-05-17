CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS idempotency_keys (
    id               UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    key              TEXT        NOT NULL,
    fingerprint      TEXT        NOT NULL,
    status           TEXT        NOT NULL CHECK (status IN ('processing', 'complete', 'failed')),
    request_method   TEXT        NOT NULL,
    request_path     TEXT        NOT NULL,
    response_status  INT,
    response_body    JSONB,
    response_headers JSONB,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at       TIMESTAMPTZ NOT NULL,
    completed_at     TIMESTAMPTZ,
    CONSTRAINT uq_idempotency_key UNIQUE (key)
);

CREATE INDEX IF NOT EXISTS idx_idempotency_keys_key        ON idempotency_keys (key);
CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at ON idempotency_keys (expires_at);
