package idempotency

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/winsongr/stripe-idempotency-engine/internal/metrics"
	"github.com/winsongr/stripe-idempotency-engine/internal/store"
)

const maxBodyBytes = 1 << 20 // 1 MiB


const headerIdempotencyKey = "Idempotency-Key"

type Config struct {
	KeyTTL      time.Duration
	WaitTimeout time.Duration
}

type Middleware struct {
	store  store.Store
	cfg    Config
	logger *slog.Logger
}

func NewMiddleware(s store.Store, cfg Config, logger *slog.Logger) func(http.Handler) http.Handler {
	m := &Middleware{store: s, cfg: cfg, logger: logger}
	return m.Handler
}

func (m *Middleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(headerIdempotencyKey)
		if key == "" {
			next.ServeHTTP(w, r)
			return
		}

		start := time.Now()

		r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
		body, err := io.ReadAll(r.Body)
		r.Body.Close()
		if err != nil {
			var mbErr *http.MaxBytesError
			if errors.As(err, &mbErr) {
				m.writeError(w, http.StatusRequestEntityTooLarge, "BodyTooLarge", "request body exceeds 1MiB limit", key)
			} else {
				m.writeError(w, http.StatusBadRequest, "ReadError", "failed to read request body", key)
			}
			return
		}

		fp := FingerprintFromRequest(r, body)

		lockStart := time.Now()
		result, err := m.store.Acquire(r.Context(), store.AcquireRequest{
			Key:         key,
			Fingerprint: fp,
			Method:      r.Method,
			Path:        r.URL.Path,
		})
		metrics.LockDuration.Observe(time.Since(lockStart).Seconds())

		if err != nil {
			m.logger.Error("store acquire error", "key", key, "err", err)
			m.writeError(w, http.StatusInternalServerError, "StoreError", "idempotency store unavailable", key)
			return
		}

		switch {
		case result.Conflict:
			metrics.RequestsTotal.WithLabelValues("conflict").Inc()
			metrics.MiddlewareDuration.WithLabelValues("conflict").Observe(time.Since(start).Seconds())
			m.writeError(w, http.StatusUnprocessableEntity, "IdempotencyConflict",
				"Idempotency-Key already used with a different request body", key)
			return

		case result.Acquired && result.Stored != nil:
			metrics.RequestsTotal.WithLabelValues("hit").Inc()
			metrics.MiddlewareDuration.WithLabelValues("hit").Observe(time.Since(start).Seconds())
			m.replayResponse(w, result.Stored)
			return

		case result.InFlight:
			metrics.RequestsTotal.WithLabelValues("inflight_wait").Inc()
			waitCtx, cancel := context.WithTimeout(r.Context(), m.cfg.WaitTimeout)
			defer cancel()

			stored, err := m.store.WaitForResponse(waitCtx, key)
			if err != nil || stored == nil {
				metrics.RequestsTotal.WithLabelValues("inflight_timeout").Inc()
				metrics.MiddlewareDuration.WithLabelValues("inflight_timeout").Observe(time.Since(start).Seconds())
				w.Header().Set("Retry-After", "5")
				m.writeError(w, http.StatusServiceUnavailable, "IdempotencyTimeout",
					"A previous request with this key is still processing", key)
				return
			}

			metrics.MiddlewareDuration.WithLabelValues("inflight_wait").Observe(time.Since(start).Seconds())
			m.replayResponse(w, stored)
			return
		}

		rec := newRecorder(w)
		handlerStart := time.Now()
		next.ServeHTTP(rec, withBody(r, body))
		handlerElapsed := time.Since(handlerStart)

		statusClass := statusClass(rec.status)
		metrics.HandlerDuration.WithLabelValues(statusClass).Observe(handlerElapsed.Seconds())

		if rec.status >= 500 {
			if err := m.store.Release(r.Context(), key); err != nil {
				m.logger.Error("store release failed after 5xx", "key", key, "err", err)
			}
			metrics.RequestsTotal.WithLabelValues("miss_5xx").Inc()
			metrics.MiddlewareDuration.WithLabelValues("miss_5xx").Observe(time.Since(start).Seconds())
			return
		}

		resp := store.StoredResponse{
			Fingerprint: fp,
			Status:      rec.status,
			Headers:     rec.capturedHeaders(),
			Body:        rec.buf.Bytes(),
		}
		if err := m.store.StoreResponse(r.Context(), key, resp); err != nil {
			m.logger.Error("store response failed", "key", key, "err", err)
		}

		metrics.RequestsTotal.WithLabelValues("miss").Inc()
		metrics.MiddlewareDuration.WithLabelValues("miss").Observe(time.Since(start).Seconds())
	})
}

func (m *Middleware) replayResponse(w http.ResponseWriter, resp *store.StoredResponse) {
	for k, vs := range resp.Headers {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("X-Idempotency-Replayed", "true")
	w.WriteHeader(resp.Status)
	w.Write(resp.Body)
}

func (m *Middleware) writeError(w http.ResponseWriter, status int, code, message, key string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{
		"error":   code,
		"message": message,
		"key":     key,
	})
}

func statusClass(status int) string {
	switch {
	case status >= 500:
		return "5xx"
	case status >= 400:
		return "4xx"
	default:
		return "2xx"
	}
}

func withBody(r *http.Request, body []byte) *http.Request {
	nr := r.Clone(r.Context())
	nr.Body = io.NopCloser(bytes.NewReader(body))
	return nr
}
