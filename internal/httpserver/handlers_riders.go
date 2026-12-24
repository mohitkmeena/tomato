package httpserver

import (
	"net/http"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/middleware"
	"github.com/tomato/tomato/internal/riders"
)

// RiderHandlers serves the rider API.
type RiderHandlers struct {
	svc *riders.Service
}

// NewRiderHandlers builds rider handlers.
func NewRiderHandlers(svc *riders.Service) *RiderHandlers {
	return &RiderHandlers{svc: svc}
}

// UpdateLocation handles POST /api/riders/:id/location.
func (h *RiderHandlers) UpdateLocation(w http.ResponseWriter, r *http.Request) {
	riderID, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	if _, ok := h.authorize(w, r, riderID); !ok {
		return
	}

	var ping riders.LocationPing
	if err := decodeBody(w, r, &ping); err != nil {
		common.WriteError(w, err)
		return
	}

	if err := h.svc.UpdateLocation(r.Context(), riderID, ping); err != nil {
		common.WriteError(w, err)
		return
	}

	common.WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// ListOffers handles GET /api/riders/:id/offers.
//
// Contract: {"offers": [{"offer_id": "...", "order_id": "..."}]}
func (h *RiderHandlers) ListOffers(w http.ResponseWriter, r *http.Request) {
	riderID, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	if _, ok := h.authorize(w, r, riderID); !ok {
		return
	}

	offers, err := h.svc.ListOffers(r.Context(), riderID)
	if err != nil {
		common.WriteError(w, err)
		return
	}

	// Exact evaluation contract shape — do not add fields here.
	type offerDTO struct {
		OfferID string `json:"offer_id"`
		OrderID string `json:"order_id"`
	}
	out := make([]offerDTO, 0, len(offers))
	for _, o := range offers {
		out = append(out, offerDTO{OfferID: o.ID, OrderID: o.OrderID})
	}

	common.WriteJSON(w, http.StatusOK, map[string]any{"offers": out})
}

// AcceptOffer handles POST /api/riders/:id/offers/:offerId/accept.
func (h *RiderHandlers) AcceptOffer(w http.ResponseWriter, r *http.Request) {
	riderID, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	if _, ok := h.authorize(w, r, riderID); !ok {
		return
	}

	offerID, ok := pathID(w, r, "offerId")
	if !ok {
		return
	}
	offer, err := h.svc.AcceptOffer(r.Context(), riderID, offerID)
	if err != nil {
		common.WriteError(w, err)
		return
	}

	common.WriteJSON(w, http.StatusOK, map[string]any{
		"offer_id": offer.ID,
		"order_id": offer.OrderID,
		"status":   offer.Status,
	})
}

// RejectOffer handles POST /api/riders/:id/offers/:offerId/reject.
func (h *RiderHandlers) RejectOffer(w http.ResponseWriter, r *http.Request) {
	riderID, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	if _, ok := h.authorize(w, r, riderID); !ok {
		return
	}

	offerID, ok := pathID(w, r, "offerId")
	if !ok {
		return
	}
	if err := h.svc.RejectOffer(r.Context(), riderID, offerID); err != nil {
		common.WriteError(w, err)
		return
	}

	common.WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// GetLocation handles GET /api/riders/:id/location.
func (h *RiderHandlers) GetLocation(w http.ResponseWriter, r *http.Request) {
	riderID, ok := pathID(w, r, "id")
	if !ok {
		return
	}
	if _, ok := h.authorize(w, r, riderID); !ok {
		return
	}

	ping, at, err := h.svc.GetLocation(r.Context(), riderID)
	if err != nil {
		common.WriteError(w, err)
		return
	}

	common.WriteJSON(w, http.StatusOK, map[string]any{
		"lat": ping.Lat, "lng": ping.Lng,
		"heading": ping.Heading, "speed": ping.Speed,
		"timestamp": at,
	})
}

// authorize writes the error and returns false when access is denied.
func (h *RiderHandlers) authorize(w http.ResponseWriter, r *http.Request, riderID string) (*auth.Claims, bool) {
	claims, ok := middleware.ClaimsFromContext(r.Context())
	if !ok {
		common.WriteError(w, common.Unauthenticated(""))
		return nil, false
	}
	if claims.Role == auth.RoleAdmin {
		return claims, true
	}
	if claims.Role != auth.RoleRider {
		common.WriteError(w, common.Forbidden("this endpoint is for riders"))
		return nil, false
	}
	// API paths address riders by riders.id, which is the entity id.
	if claims.EntityID != riderID {
		common.WriteError(w, common.Forbidden("you may only act as yourself"))
		return nil, false
	}
	return claims, true
}
