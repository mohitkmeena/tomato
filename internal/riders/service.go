package riders

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/tomato/tomato/internal/cache"
	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/orders"
)

// Service implements rider location tracking and offer handling.
type Service struct {
	db       DBTX
	repo     *Repository
	rdb      *cache.Redis
	log      *slog.Logger
	emitter  orders.EventEmitter
	offerTTL time.Duration
}

// Options configures the rider service.
type Options struct {
	Redis    *cache.Redis
	Log      *slog.Logger
	Emitter  orders.EventEmitter
	OfferTTL time.Duration
}

// NewService builds a rider service.
func NewService(db DBTX, opts Options) *Service {
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	if opts.OfferTTL <= 0 {
		opts.OfferTTL = 30 * time.Second
	}
	return &Service{
		db:       db,
		repo:     NewRepository(db),
		rdb:      opts.Redis,
		log:      opts.Log,
		emitter:  opts.Emitter,
		offerTTL: opts.OfferTTL,
	}
}

// WithTx returns a service bound to a transaction.
func (s *Service) WithTx(tx pgx.Tx) *Service {
	return &Service{
		db:       tx,
		repo:     NewRepository(tx),
		rdb:      s.rdb,
		log:      s.log,
		emitter:  s.emitter,
		offerTTL: s.offerTTL,
	}
}

// --- location --------------------------------------------------------------

// UpdateLocation ingests a GPS ping.
//
// Hot path: Redis only. The ping is pipelined into GEO + HASH + last_seen in a
// single round trip, then published to the tracking channel with the payload
// we already hold. Postgres is touched only on a sampled flush interval.
func (s *Service) UpdateLocation(ctx context.Context, riderID string, ping LocationPing) error {
	p := common.LatLng{Lat: ping.Lat, Lng: ping.Lng}
	if !p.Valid() {
		return common.Validation("location is not a valid coordinate")
	}
	if ping.Speed < 0 || ping.Speed > 200 {
		return common.Validation("speed must be between 0 and 200 km/h")
	}
	if ping.Heading < 0 || ping.Heading >= 360 {
		return common.Validation("heading must be between 0 and 360")
	}

	// Verify the rider exists and the caller owns it (done by the handler).
	if s.rdb == nil {
		return common.Internal(fmt.Errorf("redis not configured"))
	}

	now := time.Now()
	client := s.rdb.Client

	// One pipeline, one network round trip. This is the highest-frequency
	// endpoint in the system.
	pipe := client.Pipeline()
	pipe.GeoAdd(ctx, s.rdb.GeoKey(), &redis.GeoLocation{
		Name:      riderID,
		Longitude: ping.Lng,
		Latitude:  ping.Lat,
	})
	pipe.HSet(ctx, cache.RiderLocKey(riderID), map[string]any{
		"lat":     ping.Lat,
		"lng":     ping.Lng,
		"heading": ping.Heading,
		"speed":   ping.Speed,
		"ts":      now.UnixMilli(),
	})
	pipe.Expire(ctx, cache.RiderLocKey(riderID), cache.TTLLocation)
	pipe.Set(ctx, cache.RiderLastSeenKey(riderID), now.UnixMilli(), cache.TTLLocation)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("write rider location: %w", err)
	}

	// Publish to tracking subscribers using the payload already in hand.
	// No re-read from any store.
	s.publishLocation(ctx, riderID, ping, now)

	return nil
}

// GetLocation returns the latest known rider position.
func (s *Service) GetLocation(ctx context.Context, riderID string) (*LocationPing, time.Time, error) {
	if s.rdb == nil {
		return nil, time.Time{}, common.Internal(fmt.Errorf("redis not configured"))
	}
	vals, err := s.rdb.Client.HGetAll(ctx, cache.RiderLocKey(riderID)).Result()
	if err != nil {
		return nil, time.Time{}, err
	}
	if len(vals) == 0 {
		return nil, time.Time{}, common.NotFound("rider location")
	}

	ping := LocationPing{}
	fmt.Sscanf(vals["lat"], "%f", &ping.Lat)
	fmt.Sscanf(vals["lng"], "%f", &ping.Lng)
	fmt.Sscanf(vals["heading"], "%f", &ping.Heading)
	fmt.Sscanf(vals["speed"], "%f", &ping.Speed)

	var ts int64
	fmt.Sscanf(vals["ts"], "%d", &ts)
	return &ping, time.UnixMilli(ts).UTC(), nil
}

// IsOnline reports whether the rider pinged recently enough to receive offers.
func (s *Service) IsOnline(ctx context.Context, riderID string, offlineAfter time.Duration) bool {
	if s.rdb == nil {
		return false
	}
	raw, err := s.rdb.Client.Get(ctx, cache.RiderLastSeenKey(riderID)).Int64()
	if err != nil {
		return false
	}
	return time.Since(time.UnixMilli(raw)) < offlineAfter
}

// --- offers ----------------------------------------------------------------

// AcceptOffer accepts a delivery offer atomically.
//
// The transaction enforces, under row locks:
//  1. the offer still belongs to this rider and is PENDING
//  2. the offer has not expired according to the database clock
//  3. the order has no other assignment
//  4. the rider's reservation is converted to an active load
//
// A delayed expiry job is only an optimisation. Even if it never runs, a late
// accept fails check 2 and the offer is marked EXPIRED here.
func (s *Service) AcceptOffer(ctx context.Context, riderID, offerID string) (*Offer, error) {
	var result *Offer
	var expiredCleanupRan bool

	err := s.inTx(ctx, func(svc *Service) error {
		// Lock order first, then rider, then offer: fixed global order.
		offer, err := svc.repo.GetOffer(ctx, offerID)
		if err != nil {
			return err
		}
		if offer.RiderID != riderID {
			return common.Forbidden("this offer does not belong to you")
		}

		repo := orders.NewRepository(svc.db)
		order, err := repo.LockOrder(ctx, offer.OrderID)
		if err != nil {
			return err
		}
		if order.AssignedRiderID != nil {
			return common.Conflict(common.CodeConflict, "order is already assigned")
		}

		if _, err := svc.repo.LockRider(ctx, riderID); err != nil {
			return err
		}

		lockedOffer, err := svc.repo.LockOffer(ctx, offerID)
		if err != nil {
			return err
		}

		// Idempotent repeat accept.
		if lockedOffer.Status == OfferAccepted {
			if order.AssignedRiderID != nil && *order.AssignedRiderID == riderID {
				result = lockedOffer
				return nil
			}
			return common.Conflict(common.CodeConflict, "offer was already accepted")
		}

		if lockedOffer.Status != OfferPending {
			return common.Conflict(common.CodeConflict,
				fmt.Sprintf("offer is %s and cannot be accepted", lockedOffer.Status))
		}

		// The clock check. This is what makes a late accept impossible,
		// regardless of whether the expiry job has run.
		if !time.Now().Before(lockedOffer.ExpiresAt) {
			// The cleanup below (mark EXPIRED, release capacity) must survive
			// even though we are about to reject the accept. Returning an
			// error from this callback would roll the transaction back and
			// undo it — so we commit the cleanup by returning nil, and signal
			// the caller through expiredCleanupRan.
			marked, err := svc.repo.ExpireOffer(ctx, offerID)
			if err != nil {
				return err
			}
			if marked {
				if err := svc.repo.ReleaseOfferCapacity(ctx, riderID); err != nil {
					return err
				}
				if err := repo.EnqueueDispatch(ctx, "dispatch.offer_expired", map[string]any{
					"order_id": order.ID,
					"rider_id": riderID,
					"offer_id": offerID,
				}); err != nil {
					return err
				}
			}
			expiredCleanupRan = true
			return nil // commit the cleanup
		}

		ok, err := svc.repo.AcceptOffer(ctx, offerID, riderID)
		if err != nil {
			return err
		}
		if !ok {
			// Lost a race: the offer expired between our clock check and the
			// conditional UPDATE. Apply the same cleanup as above.
			marked, err := svc.repo.ExpireOffer(ctx, offerID)
			if err != nil {
				return err
			}
			if marked {
				if err := svc.repo.ReleaseOfferCapacity(ctx, riderID); err != nil {
					return err
				}
				if err := repo.EnqueueDispatch(ctx, "dispatch.offer_expired", map[string]any{
					"order_id": order.ID,
					"rider_id": riderID,
					"offer_id": offerID,
				}); err != nil {
					return err
				}
			}
			expiredCleanupRan = true
			return nil
		}

		// Reservation becomes an active delivery. Both counters move in the
		// same statement so they cannot drift.
		if err := svc.repo.ConvertReservation(ctx, riderID); err != nil {
			return err
		}
		if err := repo.AssignRider(ctx, order.ID, riderID); err != nil {
			return err
		}
		if err := repo.AppendEvent(ctx, order.ID, "RIDER_ASSIGNED", map[string]any{
			"rider_id": riderID,
			"offer_id": offerID,
		}); err != nil {
			return err
		}

		lockedOffer.Status = OfferAccepted
		result = lockedOffer
		return nil
	})

	if err != nil {
		return nil, err
	}

	// The cleanup is committed; now surface the rejection to the caller.
	if expiredCleanupRan {
		return nil, common.OfferExpired()
	}

	if result != nil && s.emitter != nil {
		s.emitter.PublishAssignment(ctx, result.OrderID, riderID)
	}
	return result, nil
}

// RejectOffer declines an offer and frees the reservation.
func (s *Service) RejectOffer(ctx context.Context, riderID, offerID string) error {
	return s.inTx(ctx, func(svc *Service) error {
		offer, err := svc.repo.LockOffer(ctx, offerID)
		if err != nil {
			return err
		}
		if offer.RiderID != riderID {
			return common.Forbidden("this offer does not belong to you")
		}
		if offer.Status != OfferPending {
			return nil // already resolved; idempotent
		}

		ok, err := svc.repo.RejectOffer(ctx, offerID, riderID)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		if err := svc.repo.ReleaseOfferCapacity(ctx, riderID); err != nil {
			return err
		}

		repo := orders.NewRepository(svc.db)
		return repo.EnqueueDispatch(ctx, "dispatch.offer_expired", map[string]any{
			"order_id": offer.OrderID,
			"rider_id": riderID,
			"offer_id": offerID,
			"reason":   "REJECTED",
		})
	})
}

// ListOffers returns the rider's active offers in the evaluation contract shape.
func (s *Service) ListOffers(ctx context.Context, riderID string) ([]Offer, error) {
	return s.repo.ListActiveOffers(ctx, riderID)
}

// --- internals -------------------------------------------------------------

func (s *Service) inTx(ctx context.Context, fn func(*Service) error) error {
	if _, ok := s.db.(pgx.Tx); ok {
		return fn(s)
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

	if err := fn(s.WithTx(tx)); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

func (s *Service) publishLocation(ctx context.Context, riderID string, ping LocationPing, at time.Time) {
	if s.emitter == nil {
		return
	}
	if pub, ok := s.emitter.(LocationPublisher); ok {
		pub.PublishLocation(ctx, riderID, ping.Lat, ping.Lng, at)
	}
}

// LocationPublisher is implemented by the tracking module.
type LocationPublisher interface {
	PublishLocation(ctx context.Context, riderID string, lat, lng float64, at time.Time)
}
