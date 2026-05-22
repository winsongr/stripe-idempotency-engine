// Package bench runs end-to-end latency benchmarks against a live stack (localhost:8080).
//
//	docker compose up -d
//	go test -bench=. -benchtime=8s -cpu=1 ./bench/
package bench_test

import (
	"bytes"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

const baseURL = "http://localhost:8080"

var benchClient = &http.Client{
	Transport: &http.Transport{
		MaxIdleConnsPerHost: 32,
		MaxConnsPerHost:     32,
		IdleConnTimeout:     30 * time.Second,
	},
}

func primeKey(b *testing.B, key, body string) {
	b.Helper()
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/payments",
		bytes.NewReader([]byte(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	resp, err := benchClient.Do(req)
	if err != nil {
		b.Fatalf("prime request: %v", err)
	}
	resp.Body.Close()
}

// BenchmarkCacheHit - Redis replay path, handler never called.
func BenchmarkCacheHit(b *testing.B) {
	const key  = "bench-stable-hit-key"
	const body = `{"amount":1000,"currency":"INR","to":"acc_bench"}`
	primeKey(b, key, body)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		payload := []byte(body)
		for pb.Next() {
			req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/payments",
				bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", key)
			resp, err := benchClient.Do(req)
			if err != nil {
				b.Errorf("cache hit: %v", err)
				return
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusCreated {
				b.Errorf("cache hit: want 201, got %d", resp.StatusCode)
			}
		}
	})
}

// BenchmarkConflictDetection - fingerprint mismatch, same Redis-only path as cache hit.
func BenchmarkConflictDetection(b *testing.B) {
	const key    = "bench-stable-conflict-key"
	const prime  = `{"amount":1000,"currency":"INR","to":"acc_bench"}`
	const differ = `{"amount":9999,"currency":"INR","to":"acc_other"}`
	primeKey(b, key, prime)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		payload := []byte(differ)
		for pb.Next() {
			req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/payments",
				bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", key)
			resp, err := benchClient.Do(req)
			if err != nil {
				b.Errorf("conflict: %v", err)
				return
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusUnprocessableEntity {
				b.Errorf("conflict: want 422, got %d", resp.StatusCode)
			}
		}
	})
}

// BenchmarkCacheMiss - full handler path, unique key per iteration.
func BenchmarkCacheMiss(b *testing.B) {
	const body = `{"amount":1000,"currency":"INR","to":"acc_bench"}`
	var counter atomic.Int64

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		payload := []byte(body)
		for pb.Next() {
			key := fmt.Sprintf("bench-miss-%d", counter.Add(1))
			req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/payments",
				bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", key)
			resp, err := benchClient.Do(req)
			if err != nil {
				b.Errorf("cache miss: %v", err)
				return
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusCreated {
				b.Errorf("cache miss: want 201, got %d", resp.StatusCode)
			}
		}
	})
}
