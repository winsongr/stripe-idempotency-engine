package idempotency

import (
	"fmt"
	"time"
)

type ErrConflict struct {
	Key        string
	StoredFP   string
	IncomingFP string
}

func (e *ErrConflict) Error() string {
	return fmt.Sprintf("idempotency conflict: key %q already used with a different request body", e.Key)
}

type ErrInFlightTimeout struct {
	Key    string
	Waited time.Duration
}

func (e *ErrInFlightTimeout) Error() string {
	return fmt.Sprintf("idempotency timeout: key %q still in-flight after %s", e.Key, e.Waited)
}

type ErrStoreFailure struct {
	Op  string
	Err error
}

func (e *ErrStoreFailure) Error() string {
	return fmt.Sprintf("idempotency store failure [%s]: %v", e.Op, e.Err)
}

func (e *ErrStoreFailure) Unwrap() error {
	return e.Err
}
