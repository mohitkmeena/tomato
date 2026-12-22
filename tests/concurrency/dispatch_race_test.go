package concurrency

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/cache"
	"github.com/tomato/tomato/internal/config"
	"github.com/tomato/tomato/internal/database"
	"github.com/tomato/tomato/internal/dispatch"
	"github.com/tomato/tomato/internal/orders"
	"github.com/tomato/tomato/internal/riders"
)

var (
	env *testEnv
)

type testEnv struct {
	Cfg      *config.Config
	DB       *database.DB
	Redis    *cache.Redis
	Issuer   *auth.TokenIssuer
	Orders   *orders.Service
	Riders   *riders.Service
	Dispatch *dispatch.Service
}

func TestMain(m *testing.M) {
	if os.Getenv("DATABASE_URL") == "" {
		os.Setenv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/tomato?sslmode=disable")
	}
	if os.Getenv("REDIS_ADDR") == "" {
		os.Setenv("REDIS_ADDR", "localhost:6379")
	}
	if os.Getenv("JWT_SECRET") == "" {
		os.Setenv("JWT_SECRET", "concurrency-test-secret-16ch")
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "skip: %v\n", err)
		os.Exit(0)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, err := database.Connect(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "skip: db unavailable: %v\n", err)
		os.Exit(0)
	}
	defer db.Close()
	if err := db.Migrate(ctx, "../../migrations"); err != nil {
		fmt.Fprintf(os.Stderr, "migration failed: %v\n", err)
		os.Exit(1)
	}

	rdb, err := cache.New(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "skip: redis unavailable: %v\n", err)
		os.Exit(0)
	}
	defer rdb.Close()

	issuer := auth.NewTokenIssuer(cfg.JWTSecret, cfg.JWTExpiry)
	orderSvc := orders.NewService(db.Pool, nil, nil)
	riderSvc := riders.NewService(db.Pool, riders.Options{
		Redis: rdb, OfferTTL: 30 * time.Second,
	})
	dispatchSvc := dispatch.NewService(db.Pool, dispatch.Options{
		Redis: rdb, RadiusMeters: 5000,
		OfferTTL: 30 * time.Second, OfflineTimeout: 60 * time.Second,
	})

	env = &testEnv{
		Cfg: cfg, DB: db, Redis: rdb, Issuer: issuer,
		Orders: orderSvc, Riders: riderSvc, Dispatch: dispatchSvc,
	}

	os.Exit(m.Run())
}

// --- helpers ---------------------------------------------------------------

func createOrder(t *testing.T) string {
	t.Helper()
	ctx := context.Background()

	email := fmt.Sprintf("c-%d@test.local", time.Now().UnixNano())
	var custID, restID, orderID string

	err := env.DB.Pool.QueryRow(ctx, `
		INSERT INTO users (email, password_hash, role)
		VALUES ($1, '!', 'customer') RETURNING id`, email).Scan(&custID)
	if err != nil {
		t.Fatal(err)
	}

	err = env.DB.Pool.QueryRow(ctx, `
		INSERT INTO users (email, password_hash, role)
		VALUES ($1, '!', 'restaurant') RETURNING id`,
		fmt.Sprintf("r-%d@test.local", time.Now().UnixNano())).Scan(&restID)
	if err != nil {
		t.Fatal(err)
	}

	var restRowID string
	err = env.DB.Pool.QueryRow(ctx, `
		INSERT INTO restaurants (user_id, name, latitude, longitude)
		VALUES ($1, 'T', 12.9352, 77.6245) RETURNING id`, restID).Scan(&restRowID)
	if err != nil {
		t.Fatal(err)
	}

	err = env.DB.Pool.QueryRow(ctx, `
		INSERT INTO orders (customer_id, restaurant_id, status, total,
			delivery_latitude, delivery_longitude)
		VALUES ($1, $2, 'READY', 500, 12.9352, 77.6245)
		RETURNING id`, custID, restRowID).Scan(&orderID)
	if err != nil {
		t.Fatal(err)
	}
	return orderID
}

func createRider(t *testing.T, capacity int) string {
	t.Helper()
	ctx := context.Background()

	email := fmt.Sprintf("rid-%d@test.local", time.Now().UnixNano())
	var uid, riderID string

	err := env.DB.Pool.QueryRow(ctx, `
		INSERT INTO users (email, password_hash, role)
		VALUES ($1, '!', 'rider') RETURNING id`, email).Scan(&uid)
	if err != nil {
		t.Fatal(err)
	}

	err = env.DB.Pool.QueryRow(ctx, `
		INSERT INTO riders (user_id, capacity, status)
		VALUES ($1, $2, 'online') RETURNING id`, uid, capacity).Scan(&riderID)
	if err != nil {
		t.Fatal(err)
	}

	// Put the rider on the GEO map so dispatch can find them.
	err = env.Redis.Client.GeoAdd(ctx, env.Redis.GeoKey(), &redis.GeoLocation{
		Name: riderID, Longitude: 77.6245, Latitude: 12.9352,
	}).Err()
	if err != nil {
		t.Fatal(err)
	}
	env.Redis.Client.Set(ctx, "rider:last_seen:"+riderID, time.Now().UnixMilli(), time.Minute)
	return riderID
}

func riderLoad(t *testing.T, riderID string) (active, reserved int) {
	t.Helper()
	err := env.DB.Pool.QueryRow(context.Background(),
		`SELECT active_load, reserved_capacity FROM riders WHERE id = $1`,
		riderID).Scan(&active, &reserved)
	if err != nil {
		t.Fatal(err)
	}
	return
}

// --- the tests -------------------------------------------------------------

// Scenario 1: Two workers dispatch the same order simultaneously.
// Must produce exactly one assignment.
func TestTwoWorkersSameOrder(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	orderID := createOrder(t)
	_ = createRider(t, 2)

	const workers = 4
	var wg sync.WaitGroup
	var successCount int64

	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			result, err := env.Dispatch.Dispatch(context.Background(), orderID)
			if err == nil && result.OfferID != "" {
				atomic.AddInt64(&successCount, 1)
			}
		}()
	}
	wg.Wait()

	var assigned int
	err := env.DB.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM delivery_offers
		 WHERE order_id = $1 AND status IN ('PENDING','ACCEPTED')`, orderID,
	).Scan(&assigned)
	if err != nil {
		t.Fatal(err)
	}

	if assigned > 1 {
		t.Errorf("order %s has %d live offers, want at most 1", orderID, assigned)
	}
	if successCount > 1 {
		t.Errorf("expected at most 1 successful dispatch, got %d", successCount)
	}
}

// Scenario 2: Two orders race for one available rider (capacity 1).
// Exactly one should get the reservation.
func TestTwoOrdersOneRider(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	riderID := createRider(t, 1)
	orderA := createOrder(t)
	orderB := createOrder(t)

	var wg sync.WaitGroup
	var okA, okB int64

	wg.Add(2)
	go func() {
		defer wg.Done()
		res, err := env.Dispatch.TryReserve(context.Background(), orderA, riderID)
		if err == nil && res != nil {
			atomic.AddInt64(&okA, 1)
		}
	}()
	go func() {
		defer wg.Done()
		res, err := env.Dispatch.TryReserve(context.Background(), orderB, riderID)
		if err == nil && res != nil {
			atomic.AddInt64(&okB, 1)
		}
	}()
	wg.Wait()

	total := atomic.LoadInt64(&okA) + atomic.LoadInt64(&okB)
	if total != 1 {
		t.Errorf("expected exactly 1 reservation for capacity-1 rider, got %d", total)
	}

	active, reserved := riderLoad(t, riderID)
	if active+reserved > 1 {
		t.Errorf("rider capacity exceeded: active=%d reserved=%d capacity=1", active, reserved)
	}
}

// Scenario 3: Multiple riders attempt to accept the same offer.
// Only one can win.
func TestMultipleRidersSameOffer(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	orderID := createOrder(t)
	riderA := createRider(t, 2)
	riderB := createRider(t, 2)

	// Create a single offer for rider A only.
	var offerID string
	err := env.DB.Pool.QueryRow(context.Background(), `
		INSERT INTO delivery_offers (order_id, rider_id, status, expires_at)
		VALUES ($1, $2, 'PENDING', now() + interval '30 seconds')
		RETURNING id`, orderID, riderA).Scan(&offerID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.DB.Pool.Exec(context.Background(),
		`UPDATE riders SET reserved_capacity = 1 WHERE id = $1`, riderA)
	if err != nil {
		t.Fatal(err)
	}

	// Both riders try to accept the same offer (B should be rejected: not theirs).
	var wg sync.WaitGroup
	var okCount int64

	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err := env.Riders.AcceptOffer(context.Background(), riderA, offerID)
		if err == nil {
			atomic.AddInt64(&okCount, 1)
		}
	}()
	go func() {
		defer wg.Done()
		_, err := env.Riders.AcceptOffer(context.Background(), riderB, offerID)
		if err == nil {
			atomic.AddInt64(&okCount, 1)
		}
	}()
	wg.Wait()

	if atomic.LoadInt64(&okCount) != 1 {
		t.Errorf("expected exactly 1 successful accept, got %d", atomic.LoadInt64(&okCount))
	}

	assigned := assignedRiderID(t, orderID)
	if assigned == nil {
		t.Error("order should have an assigned rider after accept")
	} else if *assigned != riderA {
		t.Errorf("order assigned to %s, want %s", *assigned, riderA)
	}
}

// Scenario 4: Accept after expiry must fail.
func TestAcceptAfterExpiry(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	orderID := createOrder(t)
	riderID := createRider(t, 2)

	// Insert an offer that is already past its deadline. created_at is
	// backdated so the CHECK (expires_at > created_at) still holds — this is
	// how an offer looks to the DB once its deadline has passed.
	var offerID string
	err := env.DB.Pool.QueryRow(context.Background(), `
		INSERT INTO delivery_offers (order_id, rider_id, status, expires_at, created_at)
		VALUES ($1, $2, 'PENDING', now() - interval '1 second', now() - interval '30 seconds')
		RETURNING id`, orderID, riderID).Scan(&offerID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.DB.Pool.Exec(context.Background(),
		`UPDATE riders SET reserved_capacity = 1 WHERE id = $1`, riderID)
	if err != nil {
		t.Fatal(err)
	}

	_, err = env.Riders.AcceptOffer(context.Background(), riderID, offerID)
	if err == nil {
		t.Error("accept after expiry must fail")
	}

	assigned := assignedRiderID(t, orderID)
	if assigned != nil {
		t.Errorf("expired offer must not assign rider, got %v", assigned)
	}

	// Capacity should be released.
	_, reserved := riderLoad(t, riderID)
	if reserved != 0 {
		t.Errorf("reserved_capacity after expiry = %d, want 0", reserved)
	}
}

// Scenario 5: Duplicate expiry jobs must release capacity exactly once.
func TestDuplicateExpiryReleasesOnce(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	orderID := createOrder(t)
	riderID := createRider(t, 2)

	// Backdated created_at keeps CHECK (expires_at > created_at) satisfied
	// while leaving the offer past its deadline.
	var offerID string
	err := env.DB.Pool.QueryRow(context.Background(), `
		INSERT INTO delivery_offers (order_id, rider_id, status, expires_at, created_at)
		VALUES ($1, $2, 'PENDING', now() - interval '1 second', now() - interval '30 seconds')
		RETURNING id`, orderID, riderID).Scan(&offerID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.DB.Pool.Exec(context.Background(),
		`UPDATE riders SET reserved_capacity = 2 WHERE id = $1`, riderID)
	if err != nil {
		t.Fatal(err)
	}

	// Run expiry 5 times concurrently.
	var wg sync.WaitGroup
	wg.Add(5)
	for i := 0; i < 5; i++ {
		go func() {
			defer wg.Done()
			_ = env.Dispatch.ExpireOffer(context.Background(), offerID)
		}()
	}
	wg.Wait()

	_, reserved := riderLoad(t, riderID)
	// 2 reserved, one offer expired → 1 should remain.
	if reserved != 1 {
		t.Errorf("reserved_capacity after duplicate expiry = %d, want 1 (released exactly once)", reserved)
	}
}

// Scenario 6: Capacity is nearly exhausted while multiple orders are dispatched.
// active_load must never exceed capacity.
func TestCapacityNeverExceeded(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	const capacity = 2
	const ordersCount = 6

	riderID := createRider(t, capacity)
	orderIDs := make([]string, ordersCount)
	for i := range orderIDs {
		orderIDs[i] = createOrder(t)
	}

	var wg sync.WaitGroup
	wg.Add(ordersCount)
	for _, oid := range orderIDs {
		go func(id string) {
			defer wg.Done()
			_, _ = env.Dispatch.TryReserve(context.Background(), id, riderID)
		}(oid)
	}
	wg.Wait()

	active, reserved := riderLoad(t, riderID)
	if active > capacity {
		t.Errorf("active_load = %d exceeds capacity %d", active, capacity)
	}
	if active+reserved > capacity {
		t.Errorf("active_load(%d) + reserved(%d) exceeds capacity %d",
			active, reserved, capacity)
	}
}

// Scenario 7: Concurrent accepts on the same offer — idempotent for the owner.
func TestConcurrentAcceptsSameRider(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	orderID := createOrder(t)
	riderID := createRider(t, 2)

	var offerID string
	err := env.DB.Pool.QueryRow(context.Background(), `
		INSERT INTO delivery_offers (order_id, rider_id, status, expires_at)
		VALUES ($1, $2, 'PENDING', now() + interval '30 seconds')
		RETURNING id`, orderID, riderID).Scan(&offerID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.DB.Pool.Exec(context.Background(),
		`UPDATE riders SET reserved_capacity = 1 WHERE id = $1`, riderID)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var okCount int64
	const n = 5

	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			_, err := env.Riders.AcceptOffer(context.Background(), riderID, offerID)
			if err == nil {
				atomic.AddInt64(&okCount, 1)
			}
		}()
	}
	wg.Wait()

	if atomic.LoadInt64(&okCount) < 1 {
		t.Error("at least one accept should succeed")
	}

	active, reserved := riderLoad(t, riderID)
	if active > 2 {
		t.Errorf("active_load = %d exceeds capacity 2", active)
	}
	if active+reserved > 2 {
		t.Errorf("active(%d)+reserved(%d) exceeds capacity 2", active, reserved)
	}

	assigned := assignedRiderID(t, orderID)
	if assigned == nil {
		t.Error("order should be assigned after accept")
	}
}

func assignedRiderID(t *testing.T, orderID string) *string {
	t.Helper()
	var id *string
	err := env.DB.Pool.QueryRow(context.Background(),
		`SELECT assigned_rider_id FROM orders WHERE id = $1`, orderID).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// Scenario 8: delivering an order must free the rider's capacity slot.
// A leaked active_load starves later orders of the same rider forever.
func TestDeliveryReleasesCapacity(t *testing.T) {
	if env == nil {
		t.Skip("integration environment not available")
	}

	orderID := createOrder(t)
	riderID := createRider(t, 2)

	// Simulate a completed assignment: reservation consumed, load active.
	_, err := env.DB.Pool.Exec(context.Background(), `
		UPDATE riders SET active_load = 1, reserved_capacity = 0 WHERE id = $1`,
		riderID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = env.DB.Pool.Exec(context.Background(), `
		UPDATE orders SET assigned_rider_id = $2, status = 'PICKED_UP' WHERE id = $1`,
		orderID, riderID)
	if err != nil {
		t.Fatal(err)
	}

	actor := orders.Actor{UserID: "u", EntityID: riderID, Role: "rider"}
	if _, err := env.Orders.TransitionStatus(context.Background(), orderID, actor,
		orders.StatusDelivered); err != nil {
		t.Fatalf("deliver failed: %v", err)
	}

	active, reserved := riderLoad(t, riderID)
	if active != 0 {
		t.Errorf("active_load after delivery = %d, want 0 (slot must be freed)", active)
	}
	if reserved != 0 {
		t.Errorf("reserved_capacity after delivery = %d, want 0", reserved)
	}

	// The rider must now be able to take a full new load.
	// A fresh order must reserve successfully.
	nextOrder := createOrder(t)
	if _, err := env.Dispatch.TryReserve(context.Background(), nextOrder, riderID); err != nil {
		t.Errorf("rider should have free capacity after delivery: %v", err)
	}
}
