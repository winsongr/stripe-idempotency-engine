package payment

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/winsongr/stripe-idempotency-engine/internal/config"
)

type Handler struct {
	latency time.Duration
	logger  *slog.Logger
}

func NewHandler(cfg *config.Config, logger *slog.Logger) http.Handler {
	return &Handler{latency: cfg.PaymentHandlerLatency, logger: logger}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{
			"error":   "InvalidBody",
			"message": "request body must be valid JSON",
		})
		return
	}

	if req.Amount <= 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		json.NewEncoder(w).Encode(map[string]string{
			"error":   "InvalidAmount",
			"message": "amount must be greater than zero",
		})
		return
	}
	if req.Currency == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		json.NewEncoder(w).Encode(map[string]string{
			"error":   "MissingCurrency",
			"message": "currency is required",
		})
		return
	}
	if req.To == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		json.NewEncoder(w).Encode(map[string]string{
			"error":   "MissingRecipient",
			"message": "to (recipient account) is required",
		})
		return
	}

	time.Sleep(h.latency)

	resp := Response{
		PaymentID: "pay_" + uuid.New().String()[:8],
		Amount:    req.Amount,
		Currency:  req.Currency,
		Status:    "captured",
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
	}

	h.logger.Info("payment captured",
		"payment_id", resp.PaymentID,
		"amount", resp.Amount,
		"currency", resp.Currency,
		"to", req.To,
	)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(resp)
}
