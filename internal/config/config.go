package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	RedisURL              string
	DatabaseURL           string
	KeyTTL                time.Duration
	LockTTL               time.Duration
	WaitTimeout           time.Duration
	PaymentHandlerLatency time.Duration
	Port                  int
}

func MustLoad() *Config {
	return &Config{
		RedisURL:              envOrDefault("REDIS_URL", "redis://redis:6379/0"),
		DatabaseURL:           mustEnv("DATABASE_URL"),
		KeyTTL:                durationSeconds("IDEM_KEY_TTL_S", 86400),
		LockTTL:               durationSeconds("IDEM_LOCK_TTL_S", 30),
		WaitTimeout:           durationSeconds("IDEM_WAIT_TIMEOUT_S", 30),
		PaymentHandlerLatency: durationMillis("PAYMENT_HANDLER_LATENCY_MS", 200),
		Port:                  intOrDefault("PORT", 8080),
	}
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		panic(fmt.Sprintf("required env var %s is not set", key))
	}
	return v
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func intOrDefault(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		panic(fmt.Sprintf("invalid integer for env var %s: %q", key, v))
	}
	return n
}

func durationSeconds(key string, defaultSecs int) time.Duration {
	return time.Duration(intOrDefault(key, defaultSecs)) * time.Second
}

func durationMillis(key string, defaultMs int) time.Duration {
	return time.Duration(intOrDefault(key, defaultMs)) * time.Millisecond
}
