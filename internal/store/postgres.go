package store

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const migrationSQL = `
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
`

type PostgresStore struct {
	pool   *pgxpool.Pool
	keyTTL time.Duration
}

func NewPostgresStore(ctx context.Context, connStr string, keyTTL time.Duration) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	s := &PostgresStore{pool: pool, keyTTL: keyTTL}
	if err := s.migrate(ctx); err != nil {
		return nil, fmt.Errorf("run migration: %w", err)
	}
	return s, nil
}

func (s *PostgresStore) migrate(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, migrationSQL)
	return err
}

func (s *PostgresStore) Insert(ctx context.Context, rec IdempotencyRecord) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO idempotency_keys
			(key, fingerprint, status, request_method, request_path, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (key) DO NOTHING
	`,
		rec.Key,
		rec.Fingerprint,
		StatusProcessing,
		rec.RequestMethod,
		rec.RequestPath,
		rec.ExpiresAt,
	)
	if err != nil {
		return fmt.Errorf("insert idempotency record: %w", err)
	}
	return nil
}

func (s *PostgresStore) Complete(ctx context.Context, key string, resp StoredResponse) error {
	body, err := json.Marshal(resp.Body)
	if err != nil {
		return fmt.Errorf("marshal response body: %w", err)
	}
	headers, err := json.Marshal(resp.Headers)
	if err != nil {
		return fmt.Errorf("marshal response headers: %w", err)
	}

	_, err = s.pool.Exec(ctx, `
		UPDATE idempotency_keys
		SET status          = $1,
		    response_status  = $2,
		    response_body    = $3,
		    response_headers = $4,
		    completed_at     = NOW()
		WHERE key = $5
	`,
		StatusComplete,
		resp.Status,
		body,
		headers,
		key,
	)
	if err != nil {
		return fmt.Errorf("complete idempotency record: %w", err)
	}
	return nil
}

func (s *PostgresStore) Fail(ctx context.Context, key string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE idempotency_keys
		SET status = $1, completed_at = NOW()
		WHERE key = $2
	`, StatusFailed, key)
	if err != nil {
		return fmt.Errorf("fail idempotency record: %w", err)
	}
	return nil
}

func (s *PostgresStore) Lookup(ctx context.Context, key string) (*IdempotencyRecord, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT key, fingerprint, status, request_method, request_path,
		       response_status, response_body, response_headers,
		       created_at, expires_at, completed_at
		FROM idempotency_keys
		WHERE key = $1 AND expires_at > NOW()
	`, key)

	var rec IdempotencyRecord
	var responseStatus *int
	var responseBody, responseHeaders []byte

	err := row.Scan(
		&rec.Key, &rec.Fingerprint, &rec.Status,
		&rec.RequestMethod, &rec.RequestPath,
		&responseStatus, &responseBody, &responseHeaders,
		&rec.CreatedAt, &rec.ExpiresAt, &rec.CompletedAt,
	)
	if err != nil {
		return nil, err
	}

	if responseStatus != nil && responseBody != nil {
		var body []byte
		if err := json.Unmarshal(responseBody, &body); err != nil {
			return nil, fmt.Errorf("unmarshal stored body: %w", err)
		}
		var headers map[string][]string
		if responseHeaders != nil {
			if err := json.Unmarshal(responseHeaders, &headers); err != nil {
				return nil, fmt.Errorf("unmarshal stored headers: %w", err)
			}
		}
		rec.Response = &StoredResponse{
			Fingerprint: rec.Fingerprint,
			Status:      *responseStatus,
			Headers:     headers,
			Body:        body,
		}
	}

	return &rec, nil
}

func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

func (s *PostgresStore) RunCleanup(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tag, err := s.pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE expires_at < NOW()`)
			if err != nil {
				slog.Error("idempotency key cleanup failed", "err", err)
			} else if tag.RowsAffected() > 0 {
				slog.Info("idempotency keys cleaned up", "count", tag.RowsAffected())
			}
		}
	}
}
