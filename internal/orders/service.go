package orders

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tomato/tomato/internal/common"
)

// Service contains the order lifecycle business rules.
type Service struct {
	pool   DBTX
	repo   *Repository
	events EventEmitter
	log    *slog.Logger
}

// EventEmitter publishes tracking events. Implemented by the tracking module;
// kept as an interface so orders does not depend on it.
type EventEmitter interface {
	PublishStatus(ctx context.Context, orderID string, status string)
	PublishAssignment(ctx context.Context, orderID, riderID string)
	PublishOrderCreated(ctx context.Context, orderID, status string, total int, lat, lng float64)
}

// noopEmitter is used before tracking is wired up.
type noopEmitter struct{}

func (noopEmitter) PublishStatus(context.Context, string, string)     {}
func (noopEmitter) PublishAssignment(context.Context, string, string) {}
func (noopEmitter) PublishOrderCreated(context.Context, string, string, int, float64, float64) {
}

// NewService builds an order service.
func NewService(pool DBTX, events EventEmitter, log *slog.Logger) *Service {
	if events == nil {
		events = noopEmitter{}
	}
	return &Service{
		pool:   pool,
		repo:   NewRepository(pool),
		events: events,
		log:    log,
	}
}

// WithTx returns a service bound to an open transaction.
func (s *Service) WithTx(tx pgx.Tx) *Service {
	return &Service{
		pool:   tx,
		repo:   NewRepository(tx),
		events: s.events,
		log:    s.log,
	}
}

// --- creation --------------------------------------------------------------

// CreateResult is the response of an idempotent create.
type CreateResult struct {
	Order    *Order `json:"-"`
	Status   int    `json:"-"`
	Replayed bool   `json:"-"`
}

// Create creates an order idempotently.
//
// Idempotency contract:
//   - same customer + key + body  -> original response, status 200
//   - same customer + key + other -> 409 IDEMPOTENCY_KEY_REUSED
//   - concurrent same key         -> exactly one order created
//
// The unique constraint on (customer_id, key) is the arbiter; application
// logic only decides how to interpret the outcome.
func (s *Service) Create(ctx context.Context, customerID, idemKey string, req CreateRequest) (*Order, int, error) {
	if err := validateCreate(req); err != nil {
		return nil, 0, err
	}

	reqHash := hashRequest(req)

	// Fast path: the key may already exist from a completed request.
	if existing, err := s.lookupIdempotency(ctx, customerID, idemKey); err != nil {
		return nil, 0, err
	} else if existing != nil {
		return s.replayOrConflict(ctx, existing, reqHash, idemKey)
	}

	var result *Order
	var httpStatus = 201

	err := s.inTx(ctx, func(svc *Service) error {
		// Reserve the idempotency key first. The unique constraint makes this
		// the single point of mutual exclusion for concurrent creates.
		claimed, err := svc.claimIdempotency(ctx, customerID, idemKey, reqHash)
		if err != nil {
			return err
		}
		if !claimed {
			// Lost the race: another request holds this key.
			existing, err := svc.lookupIdempotency(ctx, customerID, idemKey)
			if err != nil {
				return err
			}
			if existing == nil {
				return common.Internal(fmt.Errorf("idempotency key claimed but not found"))
			}
			if existing.RequestHash != reqHash {
				return common.IdempotencyKeyReused()
			}
			// The other request may still be in flight; tell the client to retry.
			return common.Conflict(common.CodeConflict,
				"a request with this idempotency key is already in progress")
		}

		rest, err := svc.repo.GetRestaurant(ctx, req.RestaurantID)
		if err != nil {
			return err
		}
		_ = rest // coords validated; used by dispatch via cache

		total := computeTotal(req.Items)

		order, err := svc.repo.InsertOrder(ctx, &Order{
			CustomerID:        customerID,
			RestaurantID:      req.RestaurantID,
			Total:             total,
			DeliveryLatitude:  req.DeliveryLocation.Lat,
			DeliveryLongitude: req.DeliveryLocation.Lng,
		})
		if err != nil {
			return err
		}

		if err := svc.repo.InsertItems(ctx, order.ID, req.Items); err != nil {
			return err
		}
		if err := svc.repo.AppendEvent(ctx, order.ID, "ORDER_PLACED", map[string]any{
			"total":         total,
			"restaurant_id": req.RestaurantID,
		}); err != nil {
			return err
		}

		// Persist the successful response against the key so replays return
		// the identical body.
		if err := svc.saveIdempotentResponse(ctx, customerID, idemKey, reqHash, order); err != nil {
			return err
		}

		items, err := svc.repo.ListItems(ctx, order.ID)
		if err != nil {
			return err
		}
		order.Items = items
		result = order
		return nil
	})

	if err != nil {
		var apiErr *common.APIError
		if errors.As(err, &apiErr) && apiErr.Code == common.CodeConflict {
			// In-progress race: check once more now that the tx has settled.
			if existing, lerr := s.lookupIdempotency(ctx, customerID, idemKey); lerr == nil && existing != nil {
				if existing.RequestHash == reqHash && existing.OrderID != nil {
					o, gerr := s.repo.GetOrder(ctx, *existing.OrderID)
					if gerr == nil {
						return o, 200, nil
					}
				}
				if existing.RequestHash != reqHash {
					return nil, 0, common.IdempotencyKeyReused()
				}
			}
		}
		return nil, 0, err
	}

	s.events.PublishOrderCreated(ctx, result.ID, string(StatusPlaced),
		result.Total, result.DeliveryLatitude, result.DeliveryLongitude)
	return result, httpStatus, nil
}

// Actor identifies the caller. User ID is the users row; Entity ID is the
// domain row the account acts as (riders.id / restaurants.id), which is what
// API paths and ownership columns reference.
type Actor struct {
	UserID   string
	EntityID string
	Role     string
}

// --- retrieval -------------------------------------------------------------

// Get returns an order the caller is allowed to see, with items.
func (s *Service) Get(ctx context.Context, orderID string) (*Order, error) {
	order, err := s.repo.GetOrder(ctx, orderID)
	if err != nil {
		return nil, err
	}
	items, err := s.repo.ListItems(ctx, orderID)
	if err != nil {
		return nil, err
	}
	order.Items = items
	return order, nil
}

// GetForActor loads an order and checks ownership for the given actor.
func (s *Service) GetForActor(ctx context.Context, orderID string, actor Actor) (*Order, error) {
	order, err := s.Get(ctx, orderID)
	if err != nil {
		return nil, err
	}
	if !s.canView(order, actor) {
		return nil, common.Forbidden("you may only view your own orders")
	}
	return order, nil
}

// --- status transitions ----------------------------------------------------

// StatusRequest is the body of POST /api/orders/:id/status.
type StatusRequest struct {
	Status Status `json:"status"`
}

// TransitionStatus applies a legal state transition.
//
// PLACED -> ACCEPTED is refused here: it is owned exclusively by the payment
// webhook. This is what enforces "never accept an order before payment".
func (s *Service) TransitionStatus(ctx context.Context, orderID string, actor Actor, to Status) (*Order, error) {
	var result *Order

	err := s.inTx(ctx, func(svc *Service) error {
		order, err := svc.repo.LockOrder(ctx, orderID)
		if err != nil {
			return err
		}
		if !s.canTransition(order, actor, to) {
			// Explain the actual reason rather than a generic "not allowed",
			// so a client can tell a wrong-token mistake from a not-yet-assigned
			// order from an illegal transition.
			return common.Forbidden(hintTransitionDenied(order, actor, to)).WithDetails(map[string]any{
				"order_status":      string(order.Status),
				"assigned_rider_id": order.AssignedRiderID,
				"requested_status":  string(to),
				"actor_role":        actor.Role,
				"allowed_next":      StatusStrings(NextStatuses(order.Status)),
			})
		}

		// Payment gate: only the webhook moves PLACED -> ACCEPTED.
		if order.Status == StatusPlaced && to == StatusAccepted {
			return common.PaymentRequired(
				"an order can only be accepted after a successful payment; " +
					"the payment provider webhook performs this transition")
		}

		if err := ValidateTransition(order.Status, to); err != nil {
			var te *transitionError
			if errors.As(err, &te) {
				return common.InvalidTransition(
					string(te.From()),
					string(te.To()),
					StatusStrings(NextStatuses(te.From())),
				)
			}
			return err
		}

		// ACCEPTED -> READY needs a verified payment as a backstop.
		if to == StatusReady {
			paid, err := svc.repo.HasSuccessfulPayment(ctx, orderID)
			if err != nil {
				return err
			}
			if !paid {
				return common.PaymentRequired(
					"cannot mark READY before payment succeeds")
			}
		}

		ok, err := svc.repo.UpdateStatus(ctx, orderID, order.Status, to)
		if err != nil {
			return err
		}
		if !ok {
			return common.Conflict(common.CodeConflict,
				"order status changed concurrently; retry")
		}

		if err := svc.repo.AppendEvent(ctx, orderID, "STATUS_"+string(to), map[string]any{
			"from":       string(order.Status),
			"to":         string(to),
			"actor_role": actor.Role,
		}); err != nil {
			return err
		}

		// READY triggers dispatch through the transactional outbox.
		// No rider discovery happens here — that is the worker's job.
		if to == StatusReady {
			if err := svc.repo.EnqueueDispatch(ctx, "dispatch.order_ready", map[string]any{
				"order_id": orderID,
				"reason":   "READY",
			}); err != nil {
				return fmt.Errorf("enqueue dispatch outbox: %w", err)
			}
		}

		// A completed delivery frees the rider's capacity slot in the same
		// transaction, so active_load can never leak.
		if to == StatusDelivered && order.AssignedRiderID != nil {
			if err := svc.repo.ReleaseRiderLoad(ctx, *order.AssignedRiderID); err != nil {
				return fmt.Errorf("release rider capacity: %w", err)
			}
			if err := svc.repo.AppendEvent(ctx, orderID, "RIDER_SLOT_RELEASED", map[string]any{
				"rider_id": *order.AssignedRiderID,
			}); err != nil {
				return err
			}
		}

		order.Status = to
		result = order
		return nil
	})

	if err != nil {
		return nil, err
	}

	s.events.PublishStatus(ctx, orderID, string(to))
	return result, nil
}

// GetTimeline returns the order event timeline for support tooling.
func (s *Service) GetTimeline(ctx context.Context, orderID string) ([]Event, error) {
	return s.repo.ListEvents(ctx, orderID)
}

// --- internal idempotency --------------------------------------------------

type idemRecord struct {
	RequestHash string
	OrderID     *string
	Response    json.RawMessage
	StatusCode  int
}

func (s *Service) lookupIdempotency(ctx context.Context, customerID, key string) (*idemRecord, error) {
	var rec idemRecord
	var orderID *string
	var raw []byte

	err := s.pool.QueryRow(ctx, `
		SELECT request_hash, order_id, response_body, status_code
		  FROM idempotency_keys
		 WHERE customer_id = $1 AND key = $2 AND expires_at > now()`,
		customerID, key,
	).Scan(&rec.RequestHash, &orderID, &raw, &rec.StatusCode)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	rec.OrderID = orderID
	rec.Response = raw
	return &rec, nil
}

// claimIdempotency inserts the key. Returns false when it already exists.
func (s *Service) claimIdempotency(ctx context.Context, customerID, key, reqHash string) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO idempotency_keys (customer_id, key, request_hash, expires_at)
		VALUES ($1, $2, $3, now() + interval '24 hours')
		ON CONFLICT (customer_id, key) DO NOTHING`,
		customerID, key, reqHash)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (s *Service) saveIdempotentResponse(ctx context.Context, customerID, key, reqHash string, order *Order) error {
	body, err := json.Marshal(map[string]any{
		"id":     order.ID,
		"status": order.Status,
		"total":  order.Total,
	})
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `
		UPDATE idempotency_keys
		   SET response_body = $4,
		       status_code   = 201,
		       order_id      = $5
		 WHERE customer_id = $1 AND key = $2 AND request_hash = $3`,
		customerID, key, reqHash, body, order.ID)
	return err
}

func (s *Service) replayOrConflict(ctx context.Context, rec *idemRecord, reqHash, key string) (*Order, int, error) {
	if rec.RequestHash != reqHash {
		return nil, 0, common.IdempotencyKeyReused()
	}
	if rec.OrderID == nil {
		// Key exists but the order has not been linked yet: still in flight.
		return nil, 0, common.Conflict(common.CodeConflict,
			"a request with this idempotency key is already in progress")
	}
	order, err := s.repo.GetOrder(ctx, *rec.OrderID)
	if err != nil {
		return nil, 0, err
	}
	items, err := s.repo.ListItems(ctx, order.ID)
	if err != nil {
		return nil, 0, err
	}
	order.Items = items
	return order, 200, nil
}

// --- helpers ---------------------------------------------------------------

func (s *Service) inTx(ctx context.Context, fn func(*Service) error) error {
	if _, ok := s.pool.(pgx.Tx); ok {
		return fn(s)
	}
	ts, ok := s.pool.(interface {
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

func (s *Service) canView(o *Order, actor Actor) bool {
	switch actor.Role {
	case "admin":
		return true
	case "customer":
		return o.CustomerID == actor.UserID
	case "restaurant":
		return o.RestaurantID == actor.EntityID
	case "rider":
		return o.AssignedRiderID != nil && *o.AssignedRiderID == actor.EntityID
	default:
		return false
	}
}

func (s *Service) canTransition(o *Order, actor Actor, to Status) bool {
	switch actor.Role {
	case "admin":
		return true
	case "restaurant":
		// Restaurants may only move ACCEPTED -> READY, and only their own orders.
		return to == StatusReady && o.RestaurantID == actor.EntityID
	case "rider":
		// A rider may only advance an order they are assigned to.
		if o.AssignedRiderID == nil || *o.AssignedRiderID != actor.EntityID {
			return false
		}
		return to == StatusPickedUp || to == StatusDelivered
	case "customer":
		return to == StatusCancelled && o.Status.Cancellable() && o.CustomerID == actor.UserID
	default:
		return false
	}
}

// hintTransitionDenied explains a FORBIDDEN in terms the caller can act on.
// The bare "you may not perform this status change" is true but useless: it
// does not tell a rider that the order is not assigned to them yet, or a
// restaurant that it is not their order.
func hintTransitionDenied(o *Order, actor Actor, to Status) string {
	switch actor.Role {
	case "rider":
		if o.AssignedRiderID == nil {
			return "you are not assigned to this order yet (status " +
				string(o.Status) + "); accept the delivery offer first"
		}
		if *o.AssignedRiderID != actor.EntityID {
			return "this order is assigned to a different rider"
		}
		return "a rider can only mark an order as PICKED_UP or DELIVERED"
	case "restaurant":
		if o.RestaurantID != actor.EntityID {
			return "this order belongs to a different restaurant"
		}
		if to != StatusReady {
			return "a restaurant can only mark its own orders as READY"
		}
		return "this restaurant cannot make that status change"
	case "customer":
		if o.CustomerID != actor.UserID {
			return "this order belongs to a different customer"
		}
		if to != StatusCancelled {
			return "a customer can only cancel their own order"
		}
		return "this order can no longer be cancelled (it is already " +
			string(o.Status) + ")"
	default:
		return "you may not perform this status change"
	}
}

func computeTotal(items []Item) int {
	total := 0
	for _, it := range items {
		total += it.Quantity * it.UnitPrice
	}
	return total
}

func hashRequest(req CreateRequest) string {
	b, _ := json.Marshal(req)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func validateCreate(req CreateRequest) error {
	if req.RestaurantID == "" {
		return common.Validation("restaurant_id is required")
	}
	if len(req.Items) == 0 {
		return common.Validation("items must not be empty")
	}
	if len(req.Items) > 50 {
		return common.Validation("items must not exceed 50 lines")
	}
	for i, it := range req.Items {
		if it.Name == "" {
			return common.Validation(fmt.Sprintf("items[%d].name is required", i))
		}
		if it.Quantity <= 0 {
			return common.Validation(fmt.Sprintf("items[%d].quantity must be positive", i))
		}
		if it.Quantity > 100 {
			return common.Validation(fmt.Sprintf("items[%d].quantity must not exceed 100", i))
		}
		if it.UnitPrice < 0 {
			return common.Validation(fmt.Sprintf("items[%d].unit_price must not be negative", i))
		}
	}
	loc := req.DeliveryLocation
	p := common.LatLng{Lat: loc.Lat, Lng: loc.Lng}
	if !p.Valid() {
		return common.Validation("delivery_location is not a valid coordinate")
	}
	return nil
}

// ensure time is referenced for future use without a build error.
var _ = time.Now
