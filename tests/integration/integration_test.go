package integration_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/winsongr/stripe-idempotency-engine/internal/idempotency"
	"github.com/winsongr/stripe-idempotency-engine/internal/store"
)

const (
	keyTTL      = 24 * time.Hour
	lockTTL     = 30 * time.Second
	waitTimeout = 10 * time.Second
)

func buildStack(t *testing.T) (func(http.Handler) http.Handler, func()) {
	t.Helper()
	ctx := context.Background()

	redisC, err := tcredis.Run(ctx, "redis:7-alpine")
	if err != nil {
		t.Fatalf("start redis container: %v", err)
	}

	pgC, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("idempotency"),
		tcpostgres.WithUsername("idem"),
		tcpostgres.WithPassword("idem_secret"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}

	redisURL, err := redisC.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("redis connection string: %v", err)
	}
	pgURL, err := pgC.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("pg connection string: %v", err)
	}

	redisStore, err := store.NewRedisStore(redisURL, lockTTL, keyTTL)
	if err != nil {
		t.Fatalf("new redis store: %v", err)
	}
	pgStore, err := store.NewPostgresStore(ctx, pgURL, keyTTL)
	if err != nil {
		t.Fatalf("new postgres store: %v", err)
	}

	storeCtx, storeCancel := context.WithCancel(ctx)
	tiered := store.NewTieredStore(redisStore, pgStore, keyTTL)
	tiered.Start(storeCtx)

	mw := idempotency.NewMiddleware(tiered, idempotency.Config{
		KeyTTL:      keyTTL,
		WaitTimeout: waitTimeout,
	}, slog.Default())

	cleanup := func() {
		storeCancel()
		redisC.Terminate(ctx)
		pgC.Terminate(ctx)
	}
	return mw, cleanup
}

func buildHandler(calls *atomic.Int64, status int, body string, delay time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if delay > 0 {
			time.Sleep(delay)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		w.Write([]byte(body))
	})
}

// Path A: first request executes the handler and stores the response.
func TestPathA_CacheMiss(t *testing.T) {
	mw, cleanup := buildStack(t)
	defer cleanup()

	var calls atomic.Int64
	handler := buildHandler(&calls, http.StatusCreated, `{"id":"pay_001"}`, 0)
	srv := httptest.NewServer(mw(handler))
	defer srv.Close()

	resp := doRequest(t, srv.URL, "pay-key-a", `{"amount":1000}`)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("want 201, got %d", resp.StatusCode)
	}
	if calls.Load() != 1 {
		t.Fatalf("want handler called 1 time, got %d", calls.Load())
	}
}

// Path B: second request with same key returns stored response; handler not called again.
func TestPathB_CacheHit(t *testing.T) {
	mw, cleanup := buildStack(t)
	defer cleanup()

	var calls atomic.Int64
	handler := buildHandler(&calls, http.StatusCreated, `{"id":"pay_002"}`, 0)
	srv := httptest.NewServer(mw(handler))
	defer srv.Close()

	r1 := doRequest(t, srv.URL, "pay-key-b", `{"amount":1000}`)
	r2 := doRequest(t, srv.URL, "pay-key-b", `{"amount":1000}`)

	if r1.StatusCode != http.StatusCreated || r2.StatusCode != http.StatusCreated {
		t.Fatalf("want 201/201, got %d/%d", r1.StatusCode, r2.StatusCode)
	}
	if b1, b2 := readBody(t, r1), readBody(t, r2); b1 != b2 {
		t.Fatalf("response bodies differ:\nfirst:  %s\nsecond: %s", b1, b2)
	}
	if calls.Load() != 1 {
		t.Fatalf("want handler called 1 time, got %d", calls.Load())
	}
}

// Path C: concurrent requests with the same key - handler executes exactly once,
// all callers receive identical responses.
func TestPathC_ConcurrentDuplicate(t *testing.T) {
	mw, cleanup := buildStack(t)
	defer cleanup()

	var calls atomic.Int64
	handler := buildHandler(&calls, http.StatusCreated, `{"id":"pay_003","status":"captured"}`, 200*time.Millisecond)
	srv := httptest.NewServer(mw(handler))
	defer srv.Close()

	const concurrency = 20
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: concurrency}}

	type result struct {
		status int
		body   string
	}
	results := make([]result, concurrency)
	var wg sync.WaitGroup

	for i := range concurrency {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/payments",
				strings.NewReader(`{"amount":500}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "concurrent-key-c")
			resp, err := client.Do(req)
			if err != nil {
				t.Errorf("goroutine %d: request error: %v", i, err)
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			results[i] = result{status: resp.StatusCode, body: string(b)}
		}(i)
	}
	wg.Wait()

	if n := calls.Load(); n != 1 {
		t.Errorf("handler called %d times, want exactly 1 (double-execution prevented)", n)
	}
	for i, r := range results {
		if r.status != http.StatusCreated {
			t.Errorf("goroutine %d: status %d, want 201", i, r.status)
		}
	}
	ref := results[0].body
	for i, r := range results[1:] {
		if r.body != ref {
			t.Errorf("goroutine %d body differs from goroutine 0:\ngot  %s\nwant %s", i+1, r.body, ref)
		}
	}
}

// Path D: same key, different body returns 422 Conflict.
func TestPathD_FingerprintConflict(t *testing.T) {
	mw, cleanup := buildStack(t)
	defer cleanup()

	var calls atomic.Int64
	handler := buildHandler(&calls, http.StatusCreated, `{"id":"pay_004"}`, 0)
	srv := httptest.NewServer(mw(handler))
	defer srv.Close()

	r1 := doRequest(t, srv.URL, "pay-key-d", `{"amount":1000}`)
	if r1.StatusCode != http.StatusCreated {
		t.Fatalf("first request: want 201, got %d", r1.StatusCode)
	}

	r2 := doRequest(t, srv.URL, "pay-key-d", `{"amount":9999}`)
	if r2.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("conflict request: want 422, got %d", r2.StatusCode)
	}

	var errBody map[string]string
	json.NewDecoder(r2.Body).Decode(&errBody)
	if errBody["error"] != "IdempotencyConflict" {
		t.Errorf("want error=IdempotencyConflict, got %q", errBody["error"])
	}
	if calls.Load() != 1 {
		t.Fatalf("want handler called 1 time, got %d", calls.Load())
	}
}

// 5xx responses must not be stored; client should be able to retry with the same key.
func TestFivexxNotStored(t *testing.T) {
	mw, cleanup := buildStack(t)
	defer cleanup()

	attempt := atomic.Int64{}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempt.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"id":"pay_retry"}`))
	})
	srv := httptest.NewServer(mw(handler))
	defer srv.Close()

	r1 := doRequest(t, srv.URL, "pay-key-5xx", `{"amount":100}`)
	if r1.StatusCode != http.StatusInternalServerError {
		t.Fatalf("first request: want 500, got %d", r1.StatusCode)
	}

	// Small delay to let the PG worker process the release
	time.Sleep(200 * time.Millisecond)

	r2 := doRequest(t, srv.URL, "pay-key-5xx", `{"amount":100}`)
	if r2.StatusCode != http.StatusCreated {
		t.Fatalf("retry after 5xx: want 201, got %d", r2.StatusCode)
	}
	if attempt.Load() != 2 {
		t.Errorf("want 2 handler calls, got %d", attempt.Load())
	}
}

func doRequest(t *testing.T, base, key, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/v1/payments", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	return resp
}

func readBody(t *testing.T, r *http.Response) string {
	t.Helper()
	defer r.Body.Close()
	b, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return string(b)
}
