package httpserver

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/middleware"
	"github.com/tomato/tomato/internal/orders"
	"github.com/tomato/tomato/internal/tracking"
)

// TrackingHandlers serves SSE order tracking.
type TrackingHandlers struct {
	orders    *orders.Service
	hub       *tracking.Hub
	eta       tracking.ETAConfig
	heartbeat time.Duration
}

// NewTrackingHandlers builds tracking handlers.
func NewTrackingHandlers(orders *orders.Service, hub *tracking.Hub, eta tracking.ETAConfig, heartbeat time.Duration) *TrackingHandlers {
	if heartbeat <= 0 {
		heartbeat = 15 * time.Second
	}
	return &TrackingHandlers{orders: orders, hub: hub, eta: eta, heartbeat: heartbeat}
}

// Track handles GET /api/orders/:id/track.
//
// SSE stream. On connect the client receives an immediate snapshot, then
// status / location / eta / heartbeat events until disconnect.
//
// EventSource cannot set headers, so authentication also accepts ?token=.
func (h *TrackingHandlers) Track(w http.ResponseWriter, r *http.Request) {
	claims, ok := middleware.ClaimsFromContext(r.Context())
	if !ok {
		common.WriteError(w, common.Unauthenticated(""))
		return
	}

	orderID := chi.URLParam(r, "id")
	order, err := h.orders.GetForActor(r.Context(), orderID, claims.UserID, string(claims.Role))
	if err != nil {
		common.WriteError(w, err)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		common.WriteError(w, common.Internal(fmt.Errorf("streaming not supported")))
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ctx := r.Context()

	// Immediate snapshot so a fresh connection always has current state.
	writeSSE(w, flusher, "status", map[string]any{
		"status":            order.Status,
		"id":                order.ID,
		"assigned_rider_id": order.AssignedRiderID,
		"total":             order.Total,
		"created_at":        order.CreatedAt,
	})

	events, unsub := h.hub.Subscribe(ctx, orderID)
	defer unsub()

	ticker := time.NewTicker(h.heartbeat)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			writeSSE(w, flusher, "heartbeat", map[string]any{
				"ts": time.Now().UTC(),
			})

		case evt, open := <-events:
			if !open {
				return
			}
			writeSSE(w, flusher, evt.Name, evt.Data)
		}
	}
}

// writeSSE formats and flushes one SSE message.
func writeSSE(w http.ResponseWriter, flusher http.Flusher, event string, data any) {
	payload, err := json.Marshal(data)
	if err != nil {
		return
	}
	// SSE framing: event name line, data line, blank line terminator.
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, payload)
	flusher.Flush()
}
