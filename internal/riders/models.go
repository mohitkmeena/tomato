package riders

import "time"

// Rider is the core rider record.
type Rider struct {
	ID               string     `json:"id"`
	UserID           string     `json:"-"`
	Capacity         int        `json:"capacity"`
	ActiveLoad       int        `json:"active_load"`
	ReservedCapacity int        `json:"reserved_capacity"`
	Status           string     `json:"status"`
	LastSeenAt       *time.Time `json:"last_seen_at,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
}

// FreeSlots returns how many more deliveries the rider can take on,
// counting pending offers as reservations.
func (r *Rider) FreeSlots() int {
	free := r.Capacity - r.ActiveLoad - r.ReservedCapacity
	if free < 0 {
		return 0
	}
	return free
}

// LocationPing is the body of POST /api/riders/:id/location.
type LocationPing struct {
	Lat     float64 `json:"lat"`
	Lng     float64 `json:"lng"`
	Heading float64 `json:"heading"`
	Speed   float64 `json:"speed"`
}

// Offer is a delivery offer made to a rider.
type Offer struct {
	ID          string     `json:"offer_id"`
	OrderID     string     `json:"order_id"`
	RiderID     string     `json:"rider_id"`
	Status      string     `json:"status"`
	ExpiresAt   time.Time  `json:"expires_at"`
	CreatedAt   time.Time  `json:"created_at"`
	RespondedAt *time.Time `json:"responded_at,omitempty"`

	// Route context so a rider can see where they are going before accepting.
	RestaurantID      string  `json:"restaurant_id,omitempty"`
	RestaurantName    string  `json:"restaurant_name,omitempty"`
	PickupLatitude    float64 `json:"pickup_lat"`
	PickupLongitude   float64 `json:"pickup_lng"`
	DeliveryLatitude  float64 `json:"delivery_lat"`
	DeliveryLongitude float64 `json:"delivery_lng"`
	Total             int     `json:"total"`
}

// OfferStatus enumerates offer lifecycle values.
const (
	OfferPending  = "PENDING"
	OfferAccepted = "ACCEPTED"
	OfferRejected = "REJECTED"
	OfferExpired  = "EXPIRED"
)
