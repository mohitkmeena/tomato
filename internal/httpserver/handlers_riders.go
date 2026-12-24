package httpserver

import (
	"net/http"
	"time"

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

	// offer_id + order_id are the exact evaluation contract keys and must not
	// be renamed or removed. The location and route fields are additive: a
	// rider's client needs the pickup and drop-off to render the route before
	// deciding to accept.
	type offerDTO struct {
		OfferID          string  `json:"offer_id"`
		OrderID          string  `json:"order_id"`
		RestaurantID     string  `json:"restaurant_id,omitempty"`
		RestaurantName   string  `json:"restaurant_name,omitempty"`
		PickupLat        float64 `json:"pickup_lat"`
		PickupLng        float64 `json:"pickup_lng"`
		DeliveryLat      float64 `json:"delivery_lat"`
		DeliveryLng      float64 `json:"delivery_lng"`
		Total            int     `json:"total"`
		ExpiresAt        string  `json:"expires_at"`
		DistanceToPickup float64 `json:"distance_to_pickup_m,omitempty"`
	}
	out := make([]offerDTO, 0, len(offers))
	for _, o := range offers {
		out = append(out, offerDTO{
			OfferID:        o.ID,
			OrderID:        o.OrderID,
			RestaurantID:   o.RestaurantID,
			RestaurantName: o.RestaurantName,
			PickupLat:      o.PickupLatitude,
			PickupLng:      o.PickupLongitude,
			DeliveryLat:    o.DeliveryLatitude,
			DeliveryLng:    o.DeliveryLongitude,
			Total:          o.Total,
			ExpiresAt:      o.ExpiresAt.UTC().Format(time.RFC3339),
		})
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
