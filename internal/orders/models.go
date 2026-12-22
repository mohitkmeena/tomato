package orders

import (
	"time"

	"github.com/tomato/tomato/internal/common"
)

// Item is a single line on an order.
type Item struct {
	Name      string `json:"name"`
	Quantity  int    `json:"quantity"`
	UnitPrice int    `json:"unit_price"` // minor currency units
}

// Order is the aggregate returned to API clients.
type Order struct {
	ID                string    `json:"id"`
	CustomerID        string    `json:"-"`
	RestaurantID      string    `json:"restaurant_id"`
	Status            Status    `json:"status"`
	Total             int       `json:"total"`
	DeliveryLatitude  float64   `json:"delivery_latitude"`
	DeliveryLongitude float64   `json:"delivery_longitude"`
	AssignedRiderID   *string   `json:"assigned_rider_id"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
	Items             []Item    `json:"items,omitempty"`
}

// DeliveryLocation is the drop-off coordinate on a create request.
type DeliveryLocation struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

// CreateRequest is the body of POST /api/orders.
type CreateRequest struct {
	RestaurantID     string           `json:"restaurant_id"`
	Items            []Item           `json:"items"`
	DeliveryLocation DeliveryLocation `json:"delivery_location"`
}

// DeliveryPoint exposes only the coordinate the tracking layer needs,
// never customer identity.
func (o *Order) DeliveryPoint() common.LatLng {
	return common.LatLng{Lat: o.DeliveryLatitude, Lng: o.DeliveryLongitude}
}
