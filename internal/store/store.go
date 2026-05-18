package store

import (
	"context"
	"time"
)

const (
	StatusProcessing = "processing"
	StatusComplete   = "complete"
	StatusFailed     = "failed"
)

type AcquireRequest struct {
	Key         string
	Fingerprint string
	Method      string
	Path        string
}

type AcquireResult struct {
	Acquired bool
	Conflict bool
	InFlight bool
	Stored   *StoredResponse
}

type StoredResponse struct {
	Fingerprint string
	Status      int
	Headers     map[string][]string
	Body        []byte
}

type IdempotencyRecord struct {
	Key           string
	Fingerprint   string
	Status        string
	RequestMethod string
	RequestPath   string
	Response      *StoredResponse
	CreatedAt     time.Time
	ExpiresAt     time.Time
	CompletedAt   *time.Time
}

type Store interface {
	Acquire(ctx context.Context, req AcquireRequest) (AcquireResult, error)
	StoreResponse(ctx context.Context, key string, resp StoredResponse) error
	WaitForResponse(ctx context.Context, key string) (*StoredResponse, error)
	Release(ctx context.Context, key string) error
}
