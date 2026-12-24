package httpserver

import (
	"io"
	"net/http"
	"time"

	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/middleware"
	"github.com/tomato/tomato/internal/orders"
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

// PayForOrder handles POST /api/orders/{id}/pay.
//
// Customer-facing convenience: settles the order by generating and processing
// a signed provider webhook, then returns that webhook so the caller can see
// exactly what was sent.
func (h *PaymentHandlers) PayForOrder(w http.ResponseWriter, r *http.Request) {
	claims, ok := middleware.ClaimsFromContext(r.Context())
	if !ok {
		common.WriteError(w, common.Unauthenticated(""))
		return
	}

	orderID, ok := pathID(w, r, "id")
	if !ok {
		return
	}

	result, err := h.svc.PayForOrder(r.Context(), orderID, orders.Actor{
		UserID:   claims.UserID,
		EntityID: claims.EntityID,
		Role:     string(claims.Role),
	})
	if err != nil {
		common.WriteError(w, err)
		return
	}

	common.WriteJSON(w, http.StatusOK, result)
}
