package store

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

const pgQueueCap = 512

type pgOp int

const (
	opInsert pgOp = iota
	opComplete
	opFail
)

type pgTask struct {
	op   pgOp
	key  string
	rec  *IdempotencyRecord
	resp *StoredResponse
}

// TieredStore composes RedisStore (L1: hot cache + lock + pub/sub) with
// PostgresStore (L2: durable audit log). Redis is always the primary path.
// PostgreSQL receives write-through records via a bounded async queue with
// exponential-backoff retry so a transient PG blip never stalls a payment.
type TieredStore struct {
	redis   *RedisStore
	pg      *PostgresStore
	keyTTL  time.Duration
	pgQueue chan pgTask
}

func NewTieredStore(redis *RedisStore, pg *PostgresStore, keyTTL time.Duration) *TieredStore {
	return &TieredStore{
		redis:   redis,
		pg:      pg,
		keyTTL:  keyTTL,
		pgQueue: make(chan pgTask, pgQueueCap),
	}
}

// Start launches the background PG retry worker. Call once after construction;
// the worker exits when ctx is cancelled.
func (t *TieredStore) Start(ctx context.Context) {
	go t.pgWorker(ctx)
}

func (t *TieredStore) Acquire(ctx context.Context, req AcquireRequest) (AcquireResult, error) {
	result, err := t.redis.Acquire(ctx, req)
	if err != nil {
		slog.Warn("redis acquire failed, degrading to pg fallback", "err", err)
		return t.pgFallbackAcquire(ctx, req)
	}

	if result.Acquired && result.Stored == nil {
		rec := IdempotencyRecord{
			Key:           req.Key,
			Fingerprint:   req.Fingerprint,
			RequestMethod: req.Method,
			RequestPath:   req.Path,
			Status:        StatusProcessing,
			ExpiresAt:     time.Now().Add(t.keyTTL),
		}
		t.enqueuePG(pgTask{op: opInsert, key: req.Key, rec: &rec})
	}

	return result, nil
}

func (t *TieredStore) StoreResponse(ctx context.Context, key string, resp StoredResponse) error {
	if err := t.redis.StoreResponse(ctx, key, resp); err != nil {
		slog.Error("redis store response failed", "key", key, "err", err)
	}
	t.enqueuePG(pgTask{op: opComplete, key: key, resp: &resp})
	return nil
}

func (t *TieredStore) WaitForResponse(ctx context.Context, key string) (*StoredResponse, error) {
	return t.redis.WaitForResponse(ctx, key)
}

func (t *TieredStore) Release(ctx context.Context, key string) error {
	if err := t.redis.Release(ctx, key); err != nil {
		slog.Error("redis release failed", "key", key, "err", err)
	}
	t.enqueuePG(pgTask{op: opFail, key: key})
	return nil
}

// enqueuePG sends a task to the background worker. Non-blocking: if the queue
// is full (PG down for an extended period), the task is logged and dropped
// rather than blocking the payment path.
func (t *TieredStore) enqueuePG(task pgTask) {
	select {
	case t.pgQueue <- task:
	default:
		slog.Error("pg write queue full, dropping task", "op", task.op, "key", task.key)
	}
}

// pgWorker drains the queue and retries each task with exponential backoff
// (100ms → 200ms → 400ms, max 3 attempts).
func (t *TieredStore) pgWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case task := <-t.pgQueue:
			t.execWithRetry(ctx, task)
		}
	}
}

func (t *TieredStore) execWithRetry(ctx context.Context, task pgTask) {
	const maxAttempts = 3
	delay := 100 * time.Millisecond

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := t.execPGTask(ctx, task)
		if err == nil {
			return
		}
		if attempt == maxAttempts {
			slog.Error("pg task failed after retries",
				"op", task.op, "key", task.key, "attempts", maxAttempts, "err", err)
			return
		}
		slog.Warn("pg task failed, retrying",
			"op", task.op, "key", task.key, "attempt", attempt, "backoff", delay, "err", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay *= 2
	}
}

func (t *TieredStore) execPGTask(ctx context.Context, task pgTask) error {
	switch task.op {
	case opInsert:
		return t.pg.Insert(ctx, *task.rec)
	case opComplete:
		return t.pg.Complete(ctx, task.key, *task.resp)
	case opFail:
		return t.pg.Fail(ctx, task.key)
	default:
		return fmt.Errorf("unknown pg op: %d", task.op)
	}
}

// pgFallbackAcquire is used when Redis is unavailable. Checks PG for an existing
// record to detect conflicts and replays. Unknown key → pass-through (best-effort).
func (t *TieredStore) pgFallbackAcquire(ctx context.Context, req AcquireRequest) (AcquireResult, error) {
	rec, err := t.pg.Lookup(ctx, req.Key)
	if err != nil {
		slog.Warn("pg fallback lookup failed, allowing request through", "key", req.Key, "err", err)
		return AcquireResult{Acquired: true}, nil
	}
	if rec == nil {
		return AcquireResult{Acquired: true}, nil
	}
	if rec.Fingerprint != req.Fingerprint {
		return AcquireResult{Conflict: true}, nil
	}
	if rec.Response != nil {
		return AcquireResult{Acquired: true, Stored: rec.Response}, nil
	}
	return AcquireResult{Acquired: true}, nil
}
