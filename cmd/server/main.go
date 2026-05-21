package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/winsongr/stripe-idempotency-engine/internal/config"
	"github.com/winsongr/stripe-idempotency-engine/internal/idempotency"
	_ "github.com/winsongr/stripe-idempotency-engine/internal/metrics"
	"github.com/winsongr/stripe-idempotency-engine/internal/payment"
	"github.com/winsongr/stripe-idempotency-engine/internal/store"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg := config.MustLoad()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	redisStore, err := store.NewRedisStore(cfg.RedisURL, cfg.LockTTL, cfg.KeyTTL)
	if err != nil {
		slog.Error("failed to init redis store", "err", err)
		os.Exit(1)
	}

	pgStore, err := store.NewPostgresStore(ctx, cfg.DatabaseURL, cfg.KeyTTL)
	if err != nil {
		slog.Error("failed to init postgres store", "err", err)
		os.Exit(1)
	}

	tiered := store.NewTieredStore(redisStore, pgStore, cfg.KeyTTL)
	tiered.Start(ctx)

	go pgStore.RunCleanup(ctx, time.Hour)

	idemMiddleware := idempotency.NewMiddleware(tiered, idempotency.Config{
		KeyTTL:      cfg.KeyTTL,
		WaitTimeout: cfg.WaitTimeout,
	}, logger)

	mux := http.NewServeMux()
	mux.Handle("POST /v1/payments", idemMiddleware(payment.NewHandler(cfg, logger)))
	mux.HandleFunc("GET /health", healthHandler(redisStore, pgStore))
	mux.Handle("GET /metrics", promhttp.Handler())

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Port),
		Handler:      mux,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 60 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	slog.Info("server starting", "port", cfg.Port)

	done := make(chan struct{})
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		slog.Info("shutting down")
		cancel()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer shutCancel()
		if err := srv.Shutdown(shutCtx); err != nil {
			slog.Error("shutdown error", "err", err)
		}
		close(done)
	}()

	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		slog.Error("server error", "err", err)
		os.Exit(1)
	}
	<-done
	slog.Info("server stopped")
}

func healthHandler(redis *store.RedisStore, pg *store.PostgresStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()

		status := map[string]string{
			"redis":    "ok",
			"postgres": "ok",
		}
		code := http.StatusOK

		if err := redis.Ping(ctx); err != nil {
			status["redis"] = fmt.Sprintf("error: %v", err)
			code = http.StatusServiceUnavailable
		}
		if err := pg.Ping(ctx); err != nil {
			status["postgres"] = fmt.Sprintf("error: %v", err)
			code = http.StatusServiceUnavailable
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(status)
	}
}
