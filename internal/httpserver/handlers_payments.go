package httpserver

import (
	"io"
	"net/http"
	"time"

	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/payments"
)

// PaymentHandlers serves the webhook endpoint.
type PaymentHandlers struct {
	svc *payments.Service
}

// NewPaymentHandlers builds payment handlers.
func NewPaymentHandlers(svc *payments.Service) *PaymentHandlers {
	return &PaymentHandlers{svc: svc}
}

// maxWebhookBytes bounds the raw body we will read for HMAC verification.
const maxWebhookBytes = 64 << 10

// Webhook handles POST /api/payments/webhook.
//
// The raw body is preserved exactly: re-encoding JSON would change the byte
// layout and invalidate the HMAC. This is why the handler reads the body
// before any parsing.
func (h *PaymentHandlers) Webhook(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxWebhookBytes))
	if err != nil {
		common.WriteError(w, common.New(common.CodePayloadTooLarge,
			"webhook body is too large", http.StatusRequestEntityTooLarge))
		return
	}

	header := r.Header.Get(payments.SignatureHeader)
	result, err := h.svc.Process(r.Context(), header, raw, time.Now().UTC())
	if err != nil {
		common.WriteError(w, err)
		return
	}

	if result.Duplicate {
		common.WriteJSON(w, http.StatusOK, map[string]any{
			"received":  true,
			"duplicate": true,
			"order_id":  result.OrderID,
		})
		return
	}

	common.WriteJSON(w, http.StatusOK, map[string]any{
		"received":  true,
		"duplicate": false,
		"order_id":  result.OrderID,
		"status":    result.Status,
	})
}
