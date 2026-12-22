package orders

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tomato/tomato/internal/common"
)

// Repository owns all SQL touching orders and their related tables.
type Repository struct {
	db DBTX
}

// DBTX is satisfied by *pgxpool.Pool, pgx.Tx and pgx.Conn.
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
}

// NewRepository builds a repository over a pool.
func NewRepository(db DBTX) *Repository { return &Repository{db: db} }

// WithTx returns a repository bound to an open transaction.
func (r *Repository) WithTx(tx pgx.Tx) *Repository { return &Repository{db: tx} }

// --- orders ----------------------------------------------------------------

const orderCols = `id, customer_id, restaurant_id, status, total,
	delivery_latitude, delivery_longitude, assigned_rider_id, created_at, updated_at`

func scanOrder(row pgx.Row) (*Order, error) {
	var o Order
	var riderID *string
	err := row.Scan(
		&o.ID, &o.CustomerID, &o.RestaurantID, &o.Status, &o.Total,
		&o.DeliveryLatitude, &o.DeliveryLongitude, &riderID,
		&o.CreatedAt, &o.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	o.AssignedRiderID = riderID
	return &o, nil
}

// InsertOrder creates the order row and returns it.
func (r *Repository) InsertOrder(ctx context.Context, o *Order) (*Order, error) {
	row := r.db.QueryRow(ctx, `
		INSERT INTO orders (customer_id, restaurant_id, status, total,
			delivery_latitude, delivery_longitude)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING `+orderCols,
		o.CustomerID, o.RestaurantID, StatusPlaced, o.Total,
		o.DeliveryLatitude, o.DeliveryLongitude,
	)
	return scanOrder(row)
}

// GetOrder loads a single order by id.
func (r *Repository) GetOrder(ctx context.Context, id string) (*Order, error) {
	row := r.db.QueryRow(ctx, `SELECT `+orderCols+` FROM orders WHERE id = $1`, id)
	o, err := scanOrder(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, common.NotFound("order")
	}
	return o, err
}

// LockOrder loads and locks an order row for update.
//
// Lock order across the system is always: orders -> riders -> delivery_offers.
func (r *Repository) LockOrder(ctx context.Context, id string) (*Order, error) {
	row := r.db.QueryRow(ctx,
		`SELECT `+orderCols+` FROM orders WHERE id = $1 FOR UPDATE`, id)
	o, err := scanOrder(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, common.NotFound("order")
	}
	return o, err
}

// UpdateStatus transitions the order status, conditional on the current value.
func (r *Repository) UpdateStatus(ctx context.Context, id string, from, to Status) (bool, error) {
	tag, err := r.db.Exec(ctx, `
		UPDATE orders
		   SET status = $2, updated_at = now()
		 WHERE id = $1 AND status = $3
	`, id, to, from)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// AssignRider records the assignment. The caller must hold the order lock and
// have already validated capacity on the rider.
func (r *Repository) AssignRider(ctx context.Context, orderID, riderID string) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE orders
		   SET assigned_rider_id = $2, updated_at = now()
		 WHERE id = $1 AND assigned_rider_id IS NULL
	`, orderID, riderID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return common.Conflict(common.CodeConflict, "order is already assigned to a rider")
	}
	return nil
}

// --- items -----------------------------------------------------------------

// InsertItems bulk-inserts line items in one round trip.
func (r *Repository) InsertItems(ctx context.Context, orderID string, items []Item) error {
	if len(items) == 0 {
		return nil
	}
	b := &pgx.Batch{}
	for _, it := range items {
		b.Queue(`
			INSERT INTO order_items (order_id, name, quantity, unit_price)
			VALUES ($1, $2, $3, $4)`, orderID, it.Name, it.Quantity, it.UnitPrice)
	}
	br := r.db.SendBatch(ctx, b)
	defer br.Close()
	for range items {
		if _, err := br.Exec(); err != nil {
			return err
		}
	}
	return br.Close()
}

// ListItems returns the line items for an order.
func (r *Repository) ListItems(ctx context.Context, orderID string) ([]Item, error) {
	rows, err := r.db.Query(ctx, `
		SELECT name, quantity, unit_price
		  FROM order_items
		 WHERE order_id = $1
		 ORDER BY name`, orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Item{}
	for rows.Next() {
		var it Item
		if err := rows.Scan(&it.Name, &it.Quantity, &it.UnitPrice); err != nil {
			return nil, err
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

// --- events ----------------------------------------------------------------

// AppendEvent writes an audit/timeline row.
func (r *Repository) AppendEvent(ctx context.Context, orderID, eventType string, meta map[string]any) error {
	if meta == nil {
		meta = map[string]any{}
	}
	_, err := r.db.Exec(ctx, `
		INSERT INTO order_events (order_id, event_type, metadata)
		VALUES ($1, $2, $3)`, orderID, eventType, metaJSONB(meta))
	return err
}

// Event is one timeline entry.
type Event struct {
	EventType string         `json:"event_type"`
	Metadata  map[string]any `json:"metadata"`
	CreatedAt any            `json:"created_at"`
}

// ListEvents returns the order timeline oldest-first.
func (r *Repository) ListEvents(ctx context.Context, orderID string) ([]Event, error) {
	rows, err := r.db.Query(ctx, `
		SELECT event_type, metadata, created_at
		  FROM order_events
		 WHERE order_id = $1
		 ORDER BY created_at ASC, id ASC`, orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Event{}
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.EventType, &e.Metadata, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// --- restaurants -----------------------------------------------------------

// Restaurant is the subset of restaurant data the order path needs.
type Restaurant struct {
	ID        string  `json:"id"`
	Name      string  `json:"name"`
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

// GetRestaurant loads a restaurant by id.
func (r *Repository) GetRestaurant(ctx context.Context, id string) (*Restaurant, error) {
	var rest Restaurant
	err := r.db.QueryRow(ctx, `
		SELECT id, name, latitude, longitude
		  FROM restaurants
		 WHERE id = $1`, id,
	).Scan(&rest.ID, &rest.Name, &rest.Latitude, &rest.Longitude)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, common.NotFound("restaurant")
	}
	if err != nil {
		return nil, err
	}
	return &rest, nil
}

// ReleaseRiderLoad frees one delivery slot on a rider.
//
// Called in the same transaction that marks an order DELIVERED, so capacity
// cannot leak if the process dies between the two writes. Lock order is
// respected: the order row is already locked by the caller before this runs.
func (r *Repository) ReleaseRiderLoad(ctx context.Context, riderID string) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE riders
		   SET active_load = GREATEST(active_load - 1, 0),
		       status      = CASE WHEN active_load <= 1 THEN 'online' ELSE status END,
		       updated_at  = now()
		 WHERE id = $1`, riderID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		// Defensive: a missing rider should not fail a delivery.
		return nil
	}
	return nil
}

// --- outbox ----------------------------------------------------------------

// EnqueueDispatch writes a dispatch job inside the caller's transaction.
// This is the transactional outbox: a committed READY transition cannot lose
// its dispatch job even if Redis is unavailable.
func (r *Repository) EnqueueDispatch(ctx context.Context, topic string, payload map[string]any) error {
	if payload == nil {
		payload = map[string]any{}
	}
	_, err := r.db.Exec(ctx, `
		INSERT INTO dispatch_outbox (topic, payload) VALUES ($1, $2)`,
		topic, metaJSONB(payload))
	return err
}

// --- payments (read side) --------------------------------------------------

// HasSuccessfulPayment reports whether the order has a verified payment.
func (r *Repository) HasSuccessfulPayment(ctx context.Context, orderID string) (bool, error) {
	var exists bool
	err := r.db.QueryRow(ctx, `
		SELECT EXISTS(
			SELECT 1 FROM payments WHERE order_id = $1 AND status = 'SUCCEEDED'
		)`, orderID).Scan(&exists)
	return exists, err
}

// --- helpers ---------------------------------------------------------------

func metaJSONB(m map[string]any) []byte {
	b, err := json.Marshal(m)
	if err != nil {
		return []byte("{}")
	}
	return b
}
