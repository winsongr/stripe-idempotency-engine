package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	RequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "idempotency_requests_total",
			Help: "Total idempotency-keyed requests by outcome.",
		},
		[]string{"result"},
	)

	LockDuration = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "idempotency_lock_duration_seconds",
			Help:    "Time spent acquiring or determining the distributed lock state.",
			Buckets: prometheus.DefBuckets,
		},
	)

	MiddlewareDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "idempotency_middleware_duration_seconds",
			Help:    "Total middleware processing time per outcome.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"result"},
	)

	HandlerDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "idempotency_handler_duration_seconds",
			Help:    "Handler execution time by HTTP status class.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"status_class"},
	)
)
