package httpserver

import (
	"net/http"
	"strings"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/middleware"
	"github.com/tomato/tomato/internal/support"
)

// SupportHandlers serves the AI support endpoint.
type SupportHandlers struct {
	svc *support.Service
}

// NewSupportHandlers builds support handlers.
func NewSupportHandlers(svc *support.Service) *SupportHandlers {
	return &SupportHandlers{svc: svc}
}

type askRequest struct {
	OrderID  string `json:"order_id"`
	Question string `json:"question"`
}

// Ask handles POST /api/support/ask.
func (h *SupportHandlers) Ask(w http.ResponseWriter, r *http.Request) {
	claims, ok := middleware.ClaimsFromContext(r.Context())
	if !ok {
		common.WriteError(w, common.Unauthenticated(""))
		return
	}

	var req askRequest
	if err := decodeBody(w, r, &req); err != nil {
		common.WriteError(w, err)
		return
	}
	if req.OrderID == "" {
		common.WriteError(w, common.Validation("order_id is required"))
		return
	}
	if strings.TrimSpace(req.Question) == "" {
		common.WriteError(w, common.Validation("question is required"))
		return
	}

	answer, err := h.svc.Ask(r.Context(), claims.UserID, string(claims.Role), req.OrderID, req.Question)
	if err != nil {
		common.WriteError(w, err)
		return
	}

	common.WriteJSON(w, http.StatusOK, answer)
}

// Metrics handles GET /api/admin/metrics (delay classification rollup).
type AdminHandlers struct {
	db DBTX
}

// NewAdminHandlers builds admin handlers.
func NewAdminHandlers(db DBTX) *AdminHandlers {
	return &AdminHandlers{db: db}
}

// Metrics returns basic operational counters.
func (h *AdminHandlers) Metrics(w http.ResponseWriter, r *http.Request) {
	claims, ok := middleware.ClaimsFromContext(r.Context())
	if !ok || claims.Role != auth.RoleAdmin {
		common.WriteError(w, common.Forbidden("admin access required"))
		return
	}

	ctx := r.Context()
	counts := map[string]int64{}

	for _, status := range []string{
		"PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED",
	} {
		var n int64
		_ = h.db.QueryRow(ctx,
			`SELECT count(*) FROM orders WHERE status = $1`, status).Scan(&n)
		counts["orders_"+strings.ToLower(status)] = n
	}

	var pendingOffers, onlineRiders int64
	_ = h.db.QueryRow(ctx,
		`SELECT count(*) FROM delivery_offers WHERE status = 'PENDING'`).Scan(&pendingOffers)
	_ = h.db.QueryRow(ctx,
		`SELECT count(*) FROM riders WHERE status <> 'offline'`).Scan(&onlineRiders)

	counts["pending_offers"] = pendingOffers
	counts["online_riders"] = onlineRiders

	common.WriteJSON(w, http.StatusOK, map[string]any{"counters": counts})
}
