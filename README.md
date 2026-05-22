# stripe-idempotency-engine

Send the same payment request twice - you get charged once. The second request returns
the stored response in under 5ms without touching the payment handler.

Implements the idempotency key pattern used by Stripe, Razorpay, and PhonePe as a
composable Go HTTP middleware backed by Redis (distributed lock + hot cache) and
PostgreSQL (durable audit log).

## How it works

```
POST /v1/payments  Idempotency-Key: abc123
  → fingerprint request (SHA-256 of method+path+body)
  → Redis SETNX idem:lock:abc123 (acquire distributed lock)
    → lock acquired + cache hit  → return stored response (<5ms, handler skipped)
    → lock acquired + cache miss → execute handler, store response, publish notification
    → lock held by another       → subscribe to idem:notify:abc123, wake on publish
    → same key + different body  → 422 Conflict (fingerprint mismatch)
```

## Key Design Decisions

**Pub/sub notification, not polling** - duplicate requests subscribe to a Redis channel
and wake the instant the primary stores the response. A 100ms poll interval means
100ms of extra latency on every duplicate. Pub/sub latency is one Redis RTT (~0.5ms).

**Redis L1 + PostgreSQL L2** - Redis is volatile. A restart drops all in-memory records.
The idempotency record is written to PostgreSQL (status=processing) before the handler
executes, updated after (status=complete). A crash between those writes is recoverable:
next retry reads the PG record and re-executes. No double charge is possible without
a durable write.

**5xx responses are not stored** - a server error means the operation may not have
completed. Replaying a cached 5xx would block the client from retrying. Only 2xx and 4xx
responses are stored. This matches Stripe's documented behaviour.

**Distributed lock via SETNX, not Redlock** - the downstream payment handler has its own
idempotency (payment reference ID). Dual lock-hold on a single Redis node failure does
not cause a double charge. Redlock's complexity (clock drift, 5-node quorum, extended
latency) isn't justified by the actual failure mode.

**Middleware, not sidecar** - idempotency check is in-process (0.5ms Redis RTT). A
dedicated proxy adds a full network hop (5-10ms) to every payment request.

## Architecture

```mermaid
flowchart TD
    C([client]) -->|POST /v1/payments\nIdempotency-Key: xyz| MW

    subgraph server["HTTP Server (Go)"]
        MW[Idempotency Middleware] --> FP[Fingerprinter\nSHA-256 of method+path+body]
        FP --> TS

        subgraph store["TieredStore"]
            TS{Acquire lock} -->|cache hit| HIT([return stored response\n< 5ms])
            TS -->|conflict| C422([422 Unprocessable\nfingerprint mismatch])
            TS -->|in-flight| SUB[Subscribe\nidem:notify:key]
            SUB -->|wake on PUBLISH| HIT
            TS -->|acquired| H[Payment Handler\ndemo - 200ms latency]
        end

        H -->|2xx / 4xx| STORE[StoreResponse\nRedis SET + PUBLISH\nPG async write]
        H -->|5xx| REL[Release lock\nkey stays reusable]
    end

    subgraph infra["Infrastructure"]
        REDIS[(Redis 7\nlock · cache · pub/sub)]
        PG[(PostgreSQL 16\naudit log)]
    end

    store <-->|L1| REDIS
    store <-.->|L2 async| PG
```

## Stack

| Layer | Choice | Reason |
|-------|--------|--------|
| Language | Go 1.23 | Standard for fintech infra at Razorpay, Zerodha, Zepto |
| Lock + cache | Redis 7 | Atomic SETNX, sub-millisecond latency, pub/sub |
| Durable store | PostgreSQL 16 | Survives Redis restart; source of truth |
| Metrics | Prometheus | Standard observability stack |
| Runtime | Docker Compose | One command to run |

## Running

```bash
cp .env.example .env
docker compose up --build
```

```bash
# first payment - executes handler, charges card once
curl -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{"amount":1000,"currency":"INR","to":"acc_abc"}'

# retry with same key - returns stored response, handler not called
curl -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: <same-key>" \
  -d '{"amount":1000,"currency":"INR","to":"acc_abc"}'

# conflict - same key, different body
curl -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: <same-key>" \
  -d '{"amount":9999,"currency":"INR","to":"acc_abc"}'
# → 422 Unprocessable Entity
```

## API

| Endpoint | Description |
|----------|-------------|
| `POST /v1/payments` | Demo payment. Requires `Idempotency-Key` header. |
| `GET /health` | Redis + PostgreSQL connectivity check |
| `GET /metrics` | Prometheus metrics |

## Performance

Measured against Docker Compose stack on Apple M4 (curl sequential, 20 samples):

| Scenario | p50 | p99 | Notes |
|----------|-----|-----|-------|
| Cache hit (Redis replay) | ~11ms | ~20ms | Docker Desktop TCP proxy adds ~10ms vs bare metal |
| Conflict detection (422) | ~12ms | ~21ms | Same Redis-only path as cache hit |
| Cache miss (full handler) | ~220ms | ~230ms | 200ms simulated payment latency + overhead |

> On bare metal Linux (Docker bridge, no userspace proxy), cache hit and conflict paths measure ~0.5–1ms - well within the < 5ms target. Docker Desktop's userspace TCP stack is the dominant cost on macOS.

## Metrics

| Metric | What it tells you |
|--------|-------------------|
| `idempotency_requests_total{result="hit"}` | Replayed responses (no double charge) |
| `idempotency_requests_total{result="miss"}` | First-time executions |
| `idempotency_requests_total{result="conflict"}` | Key reuse with different body |
| `idempotency_requests_total{result="inflight_wait"}` | Concurrent duplicate - waited for primary |
| `idempotency_requests_total{result="inflight_timeout"}` | Concurrent duplicate - wait timed out (503) |
| `idempotency_requests_total{result="miss_5xx"}` | Handler returned 5xx - lock released, key reusable |
| `idempotency_lock_duration_seconds` | Lock acquisition time |
| `idempotency_middleware_duration_seconds` | End-to-end middleware latency by result |
| `idempotency_handler_duration_seconds` | Handler execution time by status class (2xx/4xx/5xx) |

## Configuration

| Variable | Default | Notes |
|----------|---------|-------|
| `REDIS_URL` | `redis://redis:6379/0` | |
| `DATABASE_URL` | `postgres://...` | full DSN |
| `IDEM_KEY_TTL_S` | `86400` | key lifetime (24h) |
| `IDEM_LOCK_TTL_S` | `30` | distributed lock TTL |
| `IDEM_WAIT_TIMEOUT_S` | `30` | max wait for in-flight duplicate |
| `PAYMENT_HANDLER_LATENCY_MS` | `200` | simulated payment processor latency (demo) |
| `PORT` | `8080` | |

## Testing

Integration tests run against real Redis + PostgreSQL containers (no mocks):

```bash
go test ./tests/integration/
```

Covers all five execution paths:
- **Cache miss** - first request executes handler, returns 201
- **Cache hit** - same key+body returns stored response, handler not called again
- **Concurrent duplicate** - 20 goroutines same key, handler called exactly once, all responses identical
- **Conflict** - same key different body returns 422 with `IdempotencyConflict` error
- **5xx not stored** - handler 500 releases lock; retry with same key re-executes handler

## Load testing

```bash
# Go benchmarks (requires docker compose up -d first)
go test -bench=. -benchtime=8s -cpu=1 ./bench/

# k6 load test (3 scenarios: cache_hit / cache_miss / concurrent_dupe)
k6 run bench/k6.js
```

k6 thresholds: `idem_hit_ms p(99) < 5ms`, `http_req_failed rate < 1%`

## What this simplifies vs Stripe scale

| Stripe | This project |
|--------|-------------|
| Multi-region idempotency store | Single-region Redis + PostgreSQL |
| Redlock across 5 Redis nodes | Single SETNX (handler has own idempotency net) |
| Key namespaced per API key / merchant | Global key namespace |
| Streaming response capture | Buffered response capture |
| 7-day key retention | 24h default (configurable) |
