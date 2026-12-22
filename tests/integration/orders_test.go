package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/tomato/tomato/internal/orders"
	"github.com/tomato/tomato/internal/riders"
)

// TestOrderIdempotency verifies the core idempotency contract.
func TestOrderIdempotency(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	ctx := context.Background()
	custID, _ := newCustomer(t)
	restID, _ := newRestaurant(t, 12.9352, 77.6245)

	req := orders.CreateRequest{
		RestaurantID:     restID,
		Items:            []orders.Item{{Name: "pizza", Quantity: 1, UnitPrice: 250}},
		DeliveryLocation: orders.DeliveryLocation{Lat: 12.9352, Lng: 77.6245},
	}

	// First create → 201.
	order1, status1, err := env.Orders.Create(ctx, custID, "idem-key-1", req)
	if err != nil {
		t.Fatalf("first create failed: %v", err)
	}
	if status1 != 201 {
		t.Fatalf("first create status = %d, want 201", status1)
	}

	// Same key, same body → 200, same order.
	order2, status2, err := env.Orders.Create(ctx, custID, "idem-key-1", req)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if status2 != 200 {
		t.Fatalf("replay status = %d, want 200", status2)
	}
	if order1.ID != order2.ID {
		t.Errorf("replay returned different order: %s vs %s", order1.ID, order2.ID)
	}

	// Same key, different body → 409.
	reqDiff := req
	reqDiff.Items = []orders.Item{{Name: "burger", Quantity: 1, UnitPrice: 200}}
	_, _, err = env.Orders.Create(ctx, custID, "idem-key-1", reqDiff)
	if err == nil {
		t.Error("expected 409 for key reuse with different body")
	}
}

// TestConcurrentIdempotency verifies that concurrent creates with the same key
// produce exactly one order.
func TestConcurrentIdempotency(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	ctx := context.Background()
	custID, _ := newCustomer(t)
	restID, _ := newRestaurant(t, 12.9352, 77.6245)

	req := orders.CreateRequest{
		RestaurantID:     restID,
		Items:            []orders.Item{{Name: "pizza", Quantity: 1, UnitPrice: 250}},
		DeliveryLocation: orders.DeliveryLocation{Lat: 12.9352, Lng: 77.6245},
	}

	const n = 10
	var wg sync.WaitGroup
	results := make([]*orders.Order, n)
	errs := make([]error, n)
	statuses := make([]int, n)

	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(idx int) {
			defer wg.Done()
			results[idx], statuses[idx], errs[idx] = env.Orders.Create(ctx, custID, "race-key", req)
		}(i)
	}
	wg.Wait()

	// Only 201 counts as a create; 200 is a correct idempotent replay of the
	// same order. Both must resolve to exactly one order id.
	createCount := 0
	uniqueOrders := map[string]bool{}
	for i := 0; i < n; i++ {
		if errs[i] == nil && results[i] != nil {
			if statuses[i] == 201 {
				createCount++
			}
			uniqueOrders[results[i].ID] = true
		}
	}

	if createCount != 1 {
		t.Errorf("expected exactly 1 create (201) out of %d concurrent, got %d", n, createCount)
	}
	if len(uniqueOrders) != 1 {
		t.Errorf("expected exactly 1 unique order, got %d: %v", len(uniqueOrders), uniqueOrders)
	}
}

// TestStateTransitionEnforcement verifies that the payment gate is enforced.
func TestStateTransitionEnforcement(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	ctx := context.Background()
	custID, _ := newCustomer(t)
	restID, _ := newRestaurant(t, 12.9352, 77.6245)

	// The restaurant actor's EntityID is the restaurants.id.
	restActor := orders.Actor{UserID: "rest-user", EntityID: restID, Role: "restaurant"}

	req := orders.CreateRequest{
		RestaurantID:     restID,
		Items:            []orders.Item{{Name: "pizza", Quantity: 1, UnitPrice: 250}},
		DeliveryLocation: orders.DeliveryLocation{Lat: 12.9352, Lng: 77.6245},
	}
	order, _, err := env.Orders.Create(ctx, custID, "trans-key", req)
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}

	// Restaurant tries PLACED → ACCEPTED without payment → must fail.
	_, err = env.Orders.TransitionStatus(ctx, order.ID, restActor, orders.StatusAccepted)
	if err == nil {
		t.Error("restaurant should not be able to move PLACED → ACCEPTED (payment gate)")
	}

	// Restaurant tries PLACED → READY → must fail (illegal transition).
	_, err = env.Orders.TransitionStatus(ctx, order.ID, restActor, orders.StatusReady)
	if err == nil {
		t.Error("PLACED → READY should be rejected (illegal transition)")
	}

	// A different restaurant must not be able to touch this order.
	otherActor := orders.Actor{UserID: "other-user", EntityID: "other-rest", Role: "restaurant"}
	_, err = env.Orders.TransitionStatus(ctx, order.ID, otherActor, orders.StatusReady)
	if err == nil {
		t.Error("restaurant should not touch an order it does not own")
	}
}

// TestOfferAndCapacity checks the full offer → accept → capacity flow.
func TestOfferAndCapacity(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	ctx := context.Background()
	custID, _ := newCustomer(t)
	restID, _ := newRestaurant(t, 12.9352, 77.6245)

	req := orders.CreateRequest{
		RestaurantID:     restID,
		Items:            []orders.Item{{Name: "pizza", Quantity: 1, UnitPrice: 250}},
		DeliveryLocation: orders.DeliveryLocation{Lat: 12.9352, Lng: 77.6245},
	}
	order, _, err := env.Orders.Create(ctx, custID, "offer-key", req)
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}

	// Mark READY and create an offer manually for the test.
	_, err = env.DB.Pool.Exec(ctx,
		`UPDATE orders SET status = 'READY' WHERE id = $1`, order.ID)
	if err != nil {
		t.Fatal(err)
	}

	_, riderID, _ := newRider(t, 2)

	var offerID string
	err = env.DB.Pool.QueryRow(ctx, `
		INSERT INTO delivery_offers (order_id, rider_id, status, expires_at)
		VALUES ($1, $2, 'PENDING', now() + interval '30 seconds')
		RETURNING id`, order.ID, riderID).Scan(&offerID)
	if err != nil {
		t.Fatalf("create offer: %v", err)
	}

	// Reserve capacity manually (simulating the dispatch tx).
	_, err = env.DB.Pool.Exec(ctx, `
		UPDATE riders SET reserved_capacity = reserved_capacity + 1 WHERE id = $1`,
		riderID)
	if err != nil {
		t.Fatal(err)
	}

	riderSvc := riders.NewService(env.DB.Pool, riders.Options{
		Redis: env.Redis, OfferTTL: 30 * time.Second,
	})

	// Accept the offer.
	_, err = riderSvc.AcceptOffer(ctx, riderID, offerID)
	if err != nil {
		t.Fatalf("accept failed: %v", err)
	}

	active, reserved, _ := riderLoad(t, riderID)
	if active != 1 {
		t.Errorf("active_load = %d, want 1", active)
	}
	if reserved != 0 {
		t.Errorf("reserved_capacity = %d, want 0 (should be consumed on accept)", reserved)
	}

	// Verify assignment.
	assigned := assignedRider(t, order.ID)
	if assigned == nil || *assigned != riderID {
		t.Errorf("assigned_rider = %v, want %s", assigned, riderID)
	}
}

// TestExpiredOfferRejectsAccept verifies that accepting after expiry fails.
func TestExpiredOfferRejectsAccept(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	ctx := context.Background()
	custID, _ := newCustomer(t)
	restID, _ := newRestaurant(t, 12.9352, 77.6245)

	req := orders.CreateRequest{
		RestaurantID:     restID,
		Items:            []orders.Item{{Name: "pizza", Quantity: 1, UnitPrice: 250}},
		DeliveryLocation: orders.DeliveryLocation{Lat: 12.9352, Lng: 77.6245},
	}
	order, _, err := env.Orders.Create(ctx, custID, "expire-key", req)
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}

	_, err = env.DB.Pool.Exec(ctx,
		`UPDATE orders SET status = 'READY' WHERE id = $1`, order.ID)
	if err != nil {
		t.Fatal(err)
	}

	_, riderID, _ := newRider(t, 2)

	// Backdated created_at so CHECK (expires_at > created_at) holds, while
	// leaving the offer past its deadline.
	var offerID string
	err = env.DB.Pool.QueryRow(ctx, `
		INSERT INTO delivery_offers (order_id, rider_id, status, expires_at, created_at)
		VALUES ($1, $2, 'PENDING', now() - interval '1 second', now() - interval '30 seconds')
		RETURNING id`, order.ID, riderID).Scan(&offerID)
	if err != nil {
		t.Fatalf("create expired offer: %v", err)
	}

	_, err = env.DB.Pool.Exec(ctx, `
		UPDATE riders SET reserved_capacity = reserved_capacity + 1 WHERE id = $1`,
		riderID)
	if err != nil {
		t.Fatal(err)
	}

	riderSvc := riders.NewService(env.DB.Pool, riders.Options{
		Redis: env.Redis, OfferTTL: 30 * time.Second,
	})

	// Accept must fail because the offer is expired.
	_, err = riderSvc.AcceptOffer(ctx, riderID, offerID)
	if err == nil {
		t.Error("accepting an expired offer should fail")
	}

	// Order must remain unassigned.
	assigned := assignedRider(t, order.ID)
	if assigned != nil {
		t.Errorf("expired offer should not assign a rider, got %v", assigned)
	}
}
