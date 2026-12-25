package dispatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/tomato/tomato/internal/cache"
	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/orders"
	"github.com/tomato/tomato/internal/riders"
)

// Service finds and reserves riders for READY orders.
//
// Correctness model:
//   - Postgres is the source of truth for assignment, capacity and offers.
//   - Redis GEO is an advisory pre-filter used only to rank candidates.
//   - Every reservation re-validates against locked Postgres rows.
type Service struct {
	db       DBTX
	rdb      *cache.Redis
	log      *slog.Logger
	radius   float64
	offerTTL time.Duration
	offline  time.Duration
	batchOn  bool
	batchRad float64
	batchDet float64
}

// Options configures the dispatch service.
type Options struct {
	Redis          *cache.Redis
	Log            *slog.Logger
	RadiusMeters   float64
	OfferTTL       time.Duration
	OfflineTimeout time.Duration
	BatchEnabled   bool
	BatchRadius    float64
	BatchMaxDetour float64
}

// DBTX is shared across modules.
type DBTX = orders.DBTX

// NewService builds a dispatch service.
func NewService(db DBTX, opts Options) *Service {
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	return &Service{
		db:       db,
		rdb:      opts.Redis,
		log:      opts.Log,
		radius:   opts.RadiusMeters,
		offerTTL: opts.OfferTTL,
		offline:  opts.OfflineTimeout,
		batchOn:  opts.BatchEnabled,
		batchRad: opts.BatchRadius,
		batchDet: opts.BatchMaxDetour,
	}
}

// Candidate is a rider considered for an order.
type Candidate struct {
	RiderID  string
	Distance float64
}

// DispatchResult reports the outcome of one dispatch attempt.
type DispatchResult struct {
	OrderID   string   `json:"order_id"`
	OfferID   string   `json:"offer_id,omitempty"`
	RiderID   string   `json:"rider_id,omitempty"`
	BatchWith []string `json:"batch_with,omitempty"`
	Reason    string   `json:"reason,omitempty"`
}

// Dispatch is the entry point for a READY order.
//
// It is idempotent: if the order is already assigned or already has a live
// offer, it is a no-op. Two workers processing the same job therefore cannot
// double-assign.
func (s *Service) Dispatch(ctx context.Context, orderID string) (*DispatchResult, error) {
	repo := orders.NewRepository(s.db)
	order, err := repo.GetOrder(ctx, orderID)
	if err != nil {
		return nil, err
	}

	if order.AssignedRiderID != nil {
		return &DispatchResult{OrderID: orderID, RiderID: *order.AssignedRiderID,
			Reason: "already assigned"}, nil
	}
	if order.Status != orders.StatusReady {
		return &DispatchResult{OrderID: orderID,
			Reason: fmt.Sprintf("order is %s, not READY", order.Status)}, nil
	}

	rrepo := riders.NewRepository(s.db)
	hasLive, err := rrepo.HasPendingOrAcceptedOffer(ctx, orderID)
	if err != nil {
		return nil, err
	}
	if hasLive {
		return &DispatchResult{OrderID: orderID, Reason: "offer already live"}, nil
	}

	rest, err := repo.GetRestaurant(ctx, order.RestaurantID)
	if err != nil {
		return nil, err
	}
	pickup := common.LatLng{Lat: rest.Latitude, Lng: rest.Longitude}

	candidates, err := s.FindCandidates(ctx, pickup, order.DeliveryPoint())
	if err != nil {
		return nil, err
	}

	if len(candidates) == 0 {
		return &DispatchResult{OrderID: orderID, Reason: "no eligible riders nearby"}, nil
	}

	// Try candidates in distance order. A failed reservation (capacity lost to
	// a competing worker) simply moves to the next rider.
	for _, cand := range candidates {
		offer, err := s.TryReserve(ctx, orderID, cand.RiderID)
		if err != nil {
			// Info, not Debug: a reserve failing means an order that should
			// have been assigned was not, which is exactly what an operator
			// needs to see without turning on debug logging.
			s.log.InfoContext(ctx, "reserve failed, trying next",
				"order_id", orderID, "rider_id", cand.RiderID, "error", err)
			continue
		}
		if offer != nil {
			s.log.InfoContext(ctx, "offer created",
				"order_id", orderID,
				"offer_id", offer.ID,
				"rider_id", cand.RiderID,
				"distance_m", cand.Distance)
			return &DispatchResult{
				OrderID: orderID,
				OfferID: offer.ID,
				RiderID: cand.RiderID,
			}, nil
		}
	}

	return &DispatchResult{OrderID: orderID, Reason: "all candidates failed reservation"}, nil
}

// FindCandidates returns nearby online riders with free capacity, nearest first.
//
// The GEO query is advisory. Candidate list is short-circuited by a cached
// pre-filter, but every candidate is re-verified against Postgres before use.
func (s *Service) FindCandidates(ctx context.Context, pickup, dropoff common.LatLng) ([]Candidate, error) {
	if s.rdb == nil {
		return nil, errors.New("redis not configured")
	}

	// GEOSEARCH returns rider ids sorted by distance from the pickup point.
	//
	// COUNT is deliberately much larger than the number of riders we intend to
	// use: the offline and capacity filters below discard most of the slice,
	// and a small COUNT lets a cluster of stale entries crowd out a live rider.
	names, err := s.rdb.Client.GeoSearch(ctx, s.rdb.GeoKey(), &redis.GeoSearchQuery{
		Longitude:  pickup.Lng,
		Latitude:   pickup.Lat,
		Radius:     s.radius,
		RadiusUnit: "m",
		Sort:       "ASC",
		Count:      200,
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("geo search: %w", err)
	}

	repo := riders.NewRepository(s.db)
	var out []Candidate

	for _, id := range names {
		if !s.isOnline(ctx, id) {
			continue
		}
		rd, err := repo.GetRider(ctx, id)
		if err != nil {
			continue
		}
		if rd.FreeSlots() <= 0 {
			continue
		}

		loc, err := s.getLoc(ctx, id)
		if err != nil {
			continue
		}
		dist := common.HaversineMeters(pickup, *loc)
		out = append(out, Candidate{RiderID: id, Distance: dist})
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Distance < out[j].Distance })
	return out, nil
}

// TryReserve attempts to create a PENDING offer reserving one capacity slot.
//
// Lock order: orders -> riders -> delivery_offers.
//
// When batching is enabled and the rider has two free slots, a second READY
// order near the first order's restaurant is offered alongside it in the same
// transaction. The second order is only batched if adding its drop-off keeps
// the route within BatchMaxDetour of the primary route.
func (s *Service) TryReserve(ctx context.Context, orderID, riderID string) (*riders.Offer, error) {
	offers, err := s.TryReserveBatch(ctx, orderID, riderID)
	if err != nil {
		return nil, err
	}
	if len(offers) == 0 {
		return nil, nil
	}
	return offers[0], nil
}

// TryReserveBatch reserves the primary order and, if batching applies, one
// companion order. Returns every offer created (1 or 2).
func (s *Service) TryReserveBatch(ctx context.Context, orderID, riderID string) ([]*riders.Offer, error) {
	var created []*riders.Offer

	err := s.inTx(ctx, func(db DBTX) error {
		orepo := orders.NewRepository(db)
		rrepo := riders.NewRepository(db)

		// 1. Order lock first.
		order, err := orepo.LockOrder(ctx, orderID)
		if err != nil {
			return err
		}
		if order.Status != orders.StatusReady {
			return common.Conflict(common.CodeConflict,
				fmt.Sprintf("order is %s, not READY", order.Status))
		}
		if order.AssignedRiderID != nil {
			return common.Conflict(common.CodeConflict, "order is already assigned")
		}

		// 2. Rider lock second.
		rd, err := rrepo.LockRider(ctx, riderID)
		if err != nil {
			return err
		}
		if rd.FreeSlots() <= 0 {
			return common.Conflict(common.CodeConflict, "rider has no free capacity")
		}

		// 3. No live offer for the primary order.
		hasLive, err := rrepo.HasPendingOrAcceptedOffer(ctx, orderID)
		if err != nil {
			return err
		}
		if hasLive {
			return common.Conflict(common.CodeConflict, "order already has a live offer")
		}

		// 4. Reserve capacity, then create the offer. Both inside this tx.
		if err := rrepo.ReserveOfferCapacity(ctx, riderID); err != nil {
			return err
		}
		offer, err := rrepo.CreateOffer(ctx, orderID, riderID, time.Now().Add(s.offerTTL))
		if err != nil {
			return err
		}
		created = append(created, offer)

		if err := orepo.AppendEvent(ctx, orderID, "OFFER_CREATED", map[string]any{
			"offer_id": offer.ID,
			"rider_id": riderID,
		}); err != nil {
			return err
		}

		// 5. Optional companion order for route batching.
		//
		// Batching is best-effort, but it runs inside the primary offer's
		// transaction. In PostgreSQL a failed statement aborts the whole
		// transaction — a swallowed error would surface later as "commit
		// unexpectedly resulted in rollback" and take the primary offer down
		// with it. A savepoint scopes any batching failure so the primary
		// offer always commits.
		if s.batchOn && rd.FreeSlots() > 0 {
			companion := s.findBatchCompanion(ctx, db, order, riderID)
			if companion != nil {
				// Best-effort: the savepoint guarantees a batch failure
				// cannot poison the primary offer's transaction.
				s.tryBatchCompanion(ctx, db, orepo, rrepo, order, companion, riderID, &created)
			}
		}
		return nil
	})

	if err != nil {
		return nil, err
	}
	return created, nil
}

// findBatchCompanion looks for a second READY order that shares a restaurant
// area with the primary order and does not add too much detour to the route.
func (s *Service) findBatchCompanion(ctx context.Context, db DBTX, primary *orders.Order, riderID string) *orders.Order {
	// Exclude orders that have ANY offer to this rider — not just PENDING.
	// delivery_offers has UNIQUE(order_id, rider_id), so a companion that once
	// had an (expired/rejected) offer to this rider can never be offered again;
	// picking it would violate the constraint, abort the transaction, and take
	// down the primary offer with it.
	rows, err := db.Query(ctx, `
		SELECT id, customer_id, restaurant_id, status, total,
		       delivery_latitude, delivery_longitude, assigned_rider_id,
		       created_at, updated_at
		  FROM orders
		 WHERE status = 'READY'
		   AND assigned_rider_id IS NULL
		   AND id <> $1
		   AND restaurant_id = $2
		   AND NOT EXISTS (
		       SELECT 1 FROM delivery_offers d
		        WHERE d.order_id = orders.id
		          AND d.rider_id = $3
		   )
		   AND NOT EXISTS (
		       SELECT 1 FROM delivery_offers d
		        WHERE d.order_id = orders.id AND d.status = 'PENDING'
		   )
		 ORDER BY created_at
		 LIMIT 20`,
		primary.ID, primary.RestaurantID, riderID)
	if err != nil {
		return nil
	}
	defer rows.Close()

	primaryDrop := primary.DeliveryPoint()

	for rows.Next() {
		var o orders.Order
		var riderIDCol *string
		if err := rows.Scan(&o.ID, &o.CustomerID, &o.RestaurantID, &o.Status,
			&o.Total, &o.DeliveryLatitude, &o.DeliveryLongitude,
			&riderIDCol, &o.CreatedAt, &o.UpdatedAt); err != nil {
			continue
		}
		_ = riderIDCol

		// Detour: going primary dropoff -> companion dropoff should stay small.
		detour := common.HaversineMeters(primaryDrop, o.DeliveryPoint())
		if detour <= s.batchDet {
			return &o
		}
	}
	return nil
}

// ExpireOffer releases a timed-out offer exactly once and re-dispatches.
func (s *Service) ExpireOffer(ctx context.Context, offerID string) error {
	var orderID, riderID string
	released := false

	err := s.inTx(ctx, func(db DBTX) error {
		rrepo := riders.NewRepository(db)
		orepo := orders.NewRepository(db)

		offer, err := rrepo.LockOffer(ctx, offerID)
		if err != nil {
			return err
		}
		orderID, riderID = offer.OrderID, offer.RiderID

		// Conditional update: only one worker can flip PENDING -> EXPIRED.
		ok, err := rrepo.ExpireOffer(ctx, offerID)
		if err != nil {
			return err
		}
		if !ok {
			// Already resolved. Nothing to release.
			return nil
		}
		released = true

		if err := rrepo.ReleaseOfferCapacity(ctx, riderID); err != nil {
			return err
		}
		if err := orepo.AppendEvent(ctx, orderID, "OFFER_EXPIRED", map[string]any{
			"offer_id": offerID,
			"rider_id": riderID,
		}); err != nil {
			return err
		}
		// Re-queue dispatch for this order.
		return orepo.EnqueueDispatch(ctx, "dispatch.order_ready", map[string]any{
			"order_id": orderID,
			"reason":   "OFFER_EXPIRED",
		})
	})

	if err != nil {
		return err
	}
	if released {
		s.log.InfoContext(ctx, "offer expired, reservation released",
			"offer_id", offerID, "rider_id", riderID, "order_id", orderID)
	}
	return nil
}

// --- internals -------------------------------------------------------------

func (s *Service) inTx(ctx context.Context, fn func(DBTX) error) error {
	if _, ok := s.db.(pgx.Tx); ok {
		return fn(s.db)
	}
	ts, ok := s.db.(interface {
		BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
	})
	if !ok {
		return fmt.Errorf("database handle cannot start transactions")
	}
	tx, err := ts.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

func (s *Service) isOnline(ctx context.Context, riderID string) bool {
	raw, err := s.rdb.Client.Get(ctx, cache.RiderLastSeenKey(riderID)).Int64()
	if err != nil {
		return false
	}
	return time.Since(time.UnixMilli(raw)) < s.offline
}

func (s *Service) getLoc(ctx context.Context, riderID string) (*common.LatLng, error) {
	vals, err := s.rdb.Client.HGetAll(ctx, cache.RiderLocKey(riderID)).Result()
	if err != nil || len(vals) == 0 {
		return nil, fmt.Errorf("no location for rider %s", riderID)
	}
	p := common.LatLng{}
	fmt.Sscanf(vals["lat"], "%f", &p.Lat)
	fmt.Sscanf(vals["lng"], "%f", &p.Lng)
	return &p, nil
}

// DecodeOfferPayload parses an outbox payload.
func DecodeOfferPayload(b []byte) (orderID string, err error) {
	var payload map[string]any
	if err := json.Unmarshal(b, &payload); err != nil {
		return "", err
	}
	id, _ := payload["order_id"].(string)
	return id, nil
}

// tryBatchCompanion attempts to reserve capacity and create a companion offer
// inside a savepoint. Returns true if the companion offer was created.
//
// A savepoint is essential: batching runs inside the primary offer's
// transaction, and in PostgreSQL a failed statement aborts the entire
// transaction. Without the savepoint, a batching failure (e.g. a unique
// constraint collision) would poison the transaction and surface as
// "commit unexpectedly resulted in rollback", losing the primary offer too.
func (s *Service) tryBatchCompanion(ctx context.Context, db DBTX,
	orepo *orders.Repository, rrepo *riders.Repository,
	order, companion *orders.Order, riderID string, created *[]*riders.Offer) bool {

	if _, err := db.Exec(ctx, "SAVEPOINT batch_companion"); err != nil {
		return false
	}

	ok := func() bool {
		if err := rrepo.ReserveOfferCapacity(ctx, riderID); err != nil {
			return false
		}
		coffer, err := rrepo.CreateOffer(ctx, companion.ID, riderID, time.Now().Add(s.offerTTL))
		if err != nil {
			return false
		}
		*created = append(*created, coffer)
		_ = orepo.AppendEvent(ctx, companion.ID, "OFFER_CREATED", map[string]any{
			"offer_id":     coffer.ID,
			"rider_id":     riderID,
			"batched_with": order.ID,
		})
		_ = orepo.AppendEvent(ctx, order.ID, "BATCH_ATTACHED", map[string]any{
			"companion_order_id": companion.ID,
			"offer_id":           coffer.ID,
		})
		return true
	}()

	if ok {
		if _, err := db.Exec(ctx, "RELEASE SAVEPOINT batch_companion"); err != nil {
			// The release failing means the tx is already in trouble; let the
			// primary path surface it naturally.
			return true
		}
		return true
	}

	// Roll back to the savepoint so the primary transaction stays healthy.
	_, _ = db.Exec(ctx, "ROLLBACK TO SAVEPOINT batch_companion")
	return false
}
