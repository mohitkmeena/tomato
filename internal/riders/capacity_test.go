package riders

import (
	"testing"
	"time"
)

func TestFreeSlots(t *testing.T) {
	cases := []struct {
		name             string
		capacity, active int
		reserved         int
		want             int
	}{
		{"empty rider", 2, 0, 0, 2},
		{"one active", 2, 1, 0, 1},
		{"one reserved", 2, 0, 1, 1},
		{"one active one reserved", 2, 1, 1, 0},
		{"full", 2, 2, 0, 0},
		{"over-allocated (defensive)", 2, 2, 1, 0},
		{"capacity 1", 1, 0, 0, 1},
		{"capacity 1 full", 1, 1, 0, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := &Rider{
				Capacity:         c.capacity,
				ActiveLoad:       c.active,
				ReservedCapacity: c.reserved,
			}
			if got := r.FreeSlots(); got != c.want {
				t.Errorf("FreeSlots() = %d, want %d", got, c.want)
			}
		})
	}
}

func TestOfferLifecycle(t *testing.T) {
	now := time.Now()
	o := &Offer{
		ID:        "offer-1",
		OrderID:   "order-1",
		RiderID:   "rider-1",
		Status:    OfferPending,
		ExpiresAt: now.Add(30 * time.Second),
		CreatedAt: now,
	}

	if o.Status != OfferPending {
		t.Fatalf("new offer status = %s, want PENDING", o.Status)
	}

	// Simulate acceptance.
	o.Status = OfferAccepted
	ts := now.Add(5 * time.Second)
	o.RespondedAt = &ts

	if o.Status != OfferAccepted {
		t.Errorf("after accept status = %s, want ACCEPTED", o.Status)
	}
}
