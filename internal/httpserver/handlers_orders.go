package httpserver

import (
	"net/http"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/middleware"
	"github.com/tomato/tomato/internal/orders"
)

// OrderHandlers serves the order API.
type OrderHandlers struct {
	svc *orders.Service
}

// NewOrderHandlers builds order handlers.
func NewOrderHandlers(svc *orders.Service) *OrderHandlers {
	return &OrderHandlers{svc: svc}
}

// Create handles POST /api/orders.
func (h *OrderHandlers) Create(w http.ResponseWriter, r *http.Request) {
	claims, ok := middleware.ClaimsFromContext(r.Context())
	if !ok {
		common.WriteError(w, common.Unauthenticated(""))
		return
	}
	if claims.Role != auth.RoleCustomer {
		common.WriteError(w, common.Forbidden("only customers may create orders"))
		return
	}

	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey == "" {
		common.WriteError(w, common.Validation("Idempotency-Key header is required"))
		return
	}
	if len(idemKey) > 255 {
		common.WriteError(w, common.Validation("Idempotency-Key must not exceed 255 characters"))
		return
	}

	var req orders.CreateRequest
	if err := decodeBody(w, r, &req); err != nil {
		common.WriteError(w, err)
		return
	}

	order, status, err := h.svc.Create(r.Context(), claims.UserID, idemKey, req)
	if err != nil {
		common.WriteError(w, err)
		return
	}

	common.WriteJSON(w, status, map[string]any{
		"id":     order.ID,
		"status": order.Status,
		"total":  order.Total,
	})
}

// Get handles GET /api/orders/:id.
func (h *OrderHandlers) Get(w http.ResponseWriter, r *http.Request) {
	claims, ok := middleware.ClaimsFromContext(r.Context())
	if !ok {
		common.WriteError(w, common.Unauthenticated(""))
		return
	}

	orderID, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	order, err := h.svc.GetForActor(r.Context(), orderID, actorFrom(claims))
	if err != nil {
		common.WriteError(w, err)
		return
	}

	common.WriteJSON(w, http.StatusOK, order)
}

// UpdateStatus handles POST /api/orders/:id/status.
func (h *OrderHandlers) UpdateStatus(w http.ResponseWriter, r *http.Request) {
	claims, ok := middleware.ClaimsFromContext(r.Context())
	if !ok {
		common.WriteError(w, common.Unauthenticated(""))
		return
	}

	var req orders.StatusRequest
	if err := decodeBody(w, r, &req); err != nil {
		common.WriteError(w, err)
		return
	}
	if req.Status == "" {
		common.WriteError(w, common.Validation("status is required"))
		return
	}

	orderID, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	order, err := h.svc.TransitionStatus(r.Context(), orderID, actorFrom(claims), req.Status)
	if err != nil {
		common.WriteError(w, err)
		return
	}

	common.WriteJSON(w, http.StatusOK, map[string]any{
		"id":     order.ID,
		"status": order.Status,
		"total":  order.Total,
	})
}

// actorFrom converts JWT claims into an orders.Actor.
func actorFrom(c *auth.Claims) orders.Actor {
	return orders.Actor{
		UserID:   c.UserID,
		EntityID: c.EntityID,
		Role:     string(c.Role),
	}
}
