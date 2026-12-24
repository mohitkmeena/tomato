package riders

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/orders"
)

// DBTX is shared with the orders package.
type DBTX = orders.DBTX

// Repository owns rider and offer SQL.
type Repository struct {
	db DBTX
}

// NewRepository builds a rider repository.
func NewRepository(db DBTX) *Repository { return &Repository{db: db} }

// WithTx returns a repository bound to a transaction.
func (r *Repository) WithTx(tx pgx.Tx) *Repository { return &Repository{db: tx} }

const riderCols = `id, user_id, capacity, active_load, reserved_capacity,
	status, last_seen_at, created_at, updated_at`

func scanRider(row pgx.Row) (*Rider, error) {
	var rd Rider
	err := row.Scan(
		&rd.ID, &rd.UserID, &rd.Capacity, &rd.ActiveLoad, &rd.ReservedCapacity,
		&rd.Status, &rd.LastSeenAt, &rd.CreatedAt, &rd.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return &rd, nil
}

// GetRider loads a rider by id.
func (r *Repository) GetRider(ctx context.Context, id string) (*Rider, error) {
	row := r.db.QueryRow(ctx,
		`SELECT `+riderCols+` FROM riders WHERE id = $1`, id)
	rd, err := scanRider(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, common.NotFound("rider")
	}
	return rd, err
}

// GetRiderByUser loads a rider by user id.
func (r *Repository) GetRiderByUser(ctx context.Context, userID string) (*Rider, error) {
	row := r.db.QueryRow(ctx,
		`SELECT `+riderCols+` FROM riders WHERE user_id = $1`, userID)
	rd, err := scanRider(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, common.NotFound("rider")
	}
	return rd, err
}

// LockRider loads and locks a rider row for update.
//
// MUST be called after the order lock to preserve the global lock order
// (orders -> riders -> delivery_offers).
func (r *Repository) LockRider(ctx context.Context, id string) (*Rider, error) {
	row := r.db.QueryRow(ctx,
		`SELECT `+riderCols+` FROM riders WHERE id = $1 FOR UPDATE`, id)
	rd, err := scanRider(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, common.NotFound("rider")
	}
	return rd, err
}

// TouchLastSeen updates the rider's last-seen timestamp and status.
func (r *Repository) TouchLastSeen(ctx context.Context, id string, status string) error {
	_, err := r.db.Exec(ctx, `
		UPDATE riders
		   SET last_seen_at = now(), status = $2, updated_at = now()
		 WHERE id = $1`, id, status)
	return err
}

// MarkOffline flips riders that have gone quiet and returns their ids so the
// caller can evict them from the Redis GEO index.
func (r *Repository) MarkOffline(ctx context.Context, olderThan time.Duration) ([]string, error) {
	rows, err := r.db.Query(ctx, `
		UPDATE riders
		   SET status = 'offline', updated_at = now()
		 WHERE status <> 'offline'
		   AND (last_seen_at IS NULL OR last_seen_at < now() - $1::interval)
		RETURNING id`,
		olderThan.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// --- capacity --------------------------------------------------------------

// ReserveOfferCapacity increments reserved_capacity under the row lock.
func (r *Repository) ReserveOfferCapacity(ctx context.Context, riderID string) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE riders
		   SET reserved_capacity = reserved_capacity + 1, updated_at = now()
		 WHERE id = $1
		   AND active_load + reserved_capacity < capacity`,
		riderID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return common.Conflict(common.CodeConflict, "rider has no free capacity")
	}
	return nil
}

// ReleaseOfferCapacity decrements reserved_capacity exactly once.
func (r *Repository) ReleaseOfferCapacity(ctx context.Context, riderID string) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE riders
		   SET reserved_capacity = reserved_capacity - 1, updated_at = now()
		 WHERE id = $1 AND reserved_capacity > 0`,
		riderID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		// Not an error: a duplicate release must be a no-op.
		return nil
	}
	return nil
}

// ConvertReservation turns a reservation into an active delivery.
func (r *Repository) ConvertReservation(ctx context.Context, riderID string) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE riders
		   SET reserved_capacity = reserved_capacity - 1,
		       active_load        = active_load + 1,
		       status             = 'busy',
		       updated_at         = now()
		 WHERE id = $1 AND reserved_capacity > 0`,
		riderID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return common.Conflict(common.CodeConflict, "rider has no reservation to convert")
	}
	return nil
}

// CompleteDelivery decrements active_load when an order is delivered.
func (r *Repository) CompleteDelivery(ctx context.Context, riderID string) error {
	_, err := r.db.Exec(ctx, `
		UPDATE riders
		   SET active_load = GREATEST(active_load - 1, 0), updated_at = now()
		 WHERE id = $1`, riderID)
	return err
}

// --- offers ----------------------------------------------------------------

const offerCols = `id, order_id, rider_id, status, expires_at, created_at, responded_at`

func scanOffer(row pgx.Row) (*Offer, error) {
	var o Offer
	err := row.Scan(&o.ID, &o.OrderID, &o.RiderID, &o.Status,
		&o.ExpiresAt, &o.CreatedAt, &o.RespondedAt)
	if err != nil {
		return nil, err
	}
	return &o, nil
}

// CreateOffer inserts a pending offer. Unique indexes reject duplicates.
func (r *Repository) CreateOffer(ctx context.Context, orderID, riderID string, expiresAt time.Time) (*Offer, error) {
	row := r.db.QueryRow(ctx, `
		INSERT INTO delivery_offers (order_id, rider_id, status, expires_at)
		VALUES ($1, $2, 'PENDING', $3)
		RETURNING `+offerCols,
		orderID, riderID, expiresAt)
	offer, err := scanOffer(row)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, common.Conflict(common.CodeConflict,
				"an offer already exists for this order")
		}
		return nil, err
	}
	return offer, nil
}

// ListActiveOffers returns pending offers for a rider.
// ListActiveOffers returns pending offers for a rider, enriched with the
// pickup (restaurant) and drop-off (order) coordinates so the rider's client
// can render the route without a second round trip.
func (r *Repository) ListActiveOffers(ctx context.Context, riderID string) ([]Offer, error) {
	rows, err := r.db.Query(ctx, `
		SELECT d.id, d.order_id, d.rider_id, d.status, d.expires_at,
		       d.created_at, d.responded_at,
		       o.delivery_latitude, o.delivery_longitude,
		       o.total,
		       rst.id, rst.name, rst.latitude, rst.longitude
		  FROM delivery_offers d
		  JOIN orders      o   ON o.id   = d.order_id
		  JOIN restaurants rst ON rst.id = o.restaurant_id
		 WHERE d.rider_id = $1 AND d.status = 'PENDING'
		 ORDER BY d.created_at DESC`, riderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Offer{}
	for rows.Next() {
		var o Offer
		if err := rows.Scan(&o.ID, &o.OrderID, &o.RiderID, &o.Status,
			&o.ExpiresAt, &o.CreatedAt, &o.RespondedAt,
			&o.DeliveryLatitude, &o.DeliveryLongitude,
			&o.Total,
			&o.RestaurantID, &o.RestaurantName, &o.PickupLatitude, &o.PickupLongitude,
		); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// GetOffer loads one offer.
func (r *Repository) GetOffer(ctx context.Context, id string) (*Offer, error) {
	row := r.db.QueryRow(ctx,
		`SELECT `+offerCols+` FROM delivery_offers WHERE id = $1`, id)
	o, err := scanOffer(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, common.NotFound("offer")
	}
	return o, err
}

// LockOffer loads and locks an offer row.
func (r *Repository) LockOffer(ctx context.Context, id string) (*Offer, error) {
	row := r.db.QueryRow(ctx,
		`SELECT `+offerCols+` FROM delivery_offers WHERE id = $1 FOR UPDATE`, id)
	o, err := scanOffer(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, common.NotFound("offer")
	}
	return o, err
}

// AcceptOffer flips an offer to ACCEPTED, but only if it is still pending and
// unexpired at the database clock. Returns false when the guard fails.
func (r *Repository) AcceptOffer(ctx context.Context, id, riderID string) (bool, error) {
	tag, err := r.db.Exec(ctx, `
		UPDATE delivery_offers
		   SET status = 'ACCEPTED', responded_at = now()
		 WHERE id = $1
		   AND rider_id = $2
		   AND status = 'PENDING'
		   AND expires_at > now()`,
		id, riderID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// ExpireOffer flips a pending, past-deadline offer to EXPIRED exactly once.
func (r *Repository) ExpireOffer(ctx context.Context, id string) (bool, error) {
	tag, err := r.db.Exec(ctx, `
		UPDATE delivery_offers
		   SET status = 'EXPIRED', responded_at = now()
		 WHERE id = $1
		   AND status = 'PENDING'
		   AND expires_at <= now()`,
		id)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// RejectOffer flips a pending offer to REJECTED exactly once.
func (r *Repository) RejectOffer(ctx context.Context, id, riderID string) (bool, error) {
	tag, err := r.db.Exec(ctx, `
		UPDATE delivery_offers
		   SET status = 'REJECTED', responded_at = now()
		 WHERE id = $1 AND rider_id = $2 AND status = 'PENDING'`,
		id, riderID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// HasPendingOrAcceptedOffer reports whether the order already has a live offer.
func (r *Repository) HasPendingOrAcceptedOffer(ctx context.Context, orderID string) (bool, error) {
	var exists bool
	err := r.db.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM delivery_offers
			 WHERE order_id = $1 AND status IN ('PENDING','ACCEPTED')
		)`, orderID).Scan(&exists)
	return exists, err
}
