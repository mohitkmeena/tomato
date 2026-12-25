package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/orders"
)

// ErrInvalidSignature is returned when webhook authentication fails.
var ErrInvalidSignature = errors.New("invalid webhook signature")

// Event types the provider sends.
const (
	TypeSucceeded = "payment.succeeded"
	TypeFailed    = "payment.failed"
)

// WebhookEvent is the payload of POST /api/payments/webhook.
type WebhookEvent struct {
	ID   string      `json:"id"`
	Type string      `json:"type"`
	Data WebhookData `json:"data"`
}

// WebhookData carries the order and amount.
type WebhookData struct {
	OrderID string `json:"order_id"`
	Amount  int    `json:"amount"`
}

// Service processes payment webhooks.
type Service struct {
	db        DBTX
	secret    string
	tolerance time.Duration
	log       *slog.Logger
	emitter   orders.EventEmitter
}

// DBTX matches the orders repository interface.
type DBTX = orders.DBTX

// Options configures the payments service.
type Options struct {
	Secret    string
	Tolerance time.Duration
	Log       *slog.Logger
	Emitter   orders.EventEmitter
}

// NewService builds a payment service.
func NewService(db DBTX, opts Options) *Service {
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	return &Service{
		db:        db,
		secret:    opts.Secret,
		tolerance: opts.Tolerance,
		log:       opts.Log,
		emitter:   opts.Emitter,
	}
}

// ProcessResult reports what happened to a webhook.
type ProcessResult struct {
	Duplicate bool   `json:"duplicate"`
	OrderID   string `json:"order_id"`
	Status    string `json:"status"`
}

// Process verifies and applies a webhook atomically.
//
// Guarantees:
//   - forged or tampered payloads are rejected before any write
//   - the same event id is processed at most once
//   - amount must match the order total
//   - PLACED -> ACCEPTED happens only here, inside the same transaction as
//     the payment row insert
func (s *Service) Process(ctx context.Context, header string, rawBody []byte, now time.Time) (*ProcessResult, error) {
	if err := Verify(s.secret, header, rawBody, now, s.tolerance); err != nil {
		return nil, common.New(common.CodeBadRequest, "webhook signature verification failed", 400)
	}

	var event WebhookEvent
	if err := json.Unmarshal(rawBody, &event); err != nil {
		return nil, common.New(common.CodeBadRequest, "webhook body is not valid JSON", 400)
	}
	if event.ID == "" {
		return nil, common.New(common.CodeBadRequest, "event id is required", 400)
	}
	if event.Type != TypeSucceeded && event.Type != TypeFailed {
		return nil, common.New(common.CodeBadRequest,
			fmt.Sprintf("unsupported event type %q", event.Type), 400)
	}
	if event.Data.OrderID == "" {
		return nil, common.New(common.CodeBadRequest, "data.order_id is required", 400)
	}
	if event.Data.Amount <= 0 {
		return nil, common.New(common.CodeBadRequest, "data.amount must be positive", 400)
	}

	var result *ProcessResult

	err := s.inTx(ctx, func(db DBTX) error {
		// Check the order exists BEFORE inserting the payment row. Inserting
		// first would trip the payments.order_id foreign key on an unknown
		// order and surface as a 500; the contract wants a client-visible
		// error instead.
		repo := orders.NewRepository(db)
		order, err := repo.LockOrder(ctx, event.Data.OrderID)
		if err != nil {
			var apiErr *common.APIError
			if errors.As(err, &apiErr) && apiErr.Code == common.CodeNotFound {
				return common.New(common.CodeBadRequest, fmt.Sprintf(
					"order %s does not exist", event.Data.OrderID), 400)
			}
			return err
		}

		// The order row is locked, so this check is race-free. Two unique
		// indexes protect payments: provider_event_id (per-event replay) and
		// payments_one_success_per_order (one SUCCEEDED payment per order).
		// A *different* event id for an order that is already paid would trip
		// the second index and fail the insert with a 500. Catch it here and
		// treat it as the idempotent success it is.
		if event.Type == TypeSucceeded {
			paid, err := repo.HasSuccessfulPayment(ctx, event.Data.OrderID)
			if err != nil {
				return err
			}
			if paid {
				result = &ProcessResult{
					Duplicate: true,
					OrderID:   event.Data.OrderID,
					Status:    string(order.Status),
				}
				return nil
			}
		}

		// Claim the event id next. The unique index on provider_event_id is
		// the idempotency boundary: a replay loses the insert and becomes a
		// no-op.
		tag, err := db.Exec(ctx, `
			INSERT INTO payments (order_id, provider_event_id, amount, status)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (provider_event_id) DO NOTHING`,
			event.Data.OrderID, event.ID, event.Data.Amount,
			statusFor(event.Type),
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			result = &ProcessResult{Duplicate: true, OrderID: event.Data.OrderID}
			return nil
		}

		if event.Type == TypeFailed {
			// A failed payment never advances the order.
			result = &ProcessResult{OrderID: event.Data.OrderID, Status: string(orders.StatusPlaced)}
			return nil
		}

		if order.Total != event.Data.Amount {
			return common.New(common.CodeBadRequest, fmt.Sprintf(
				"payment amount %d does not match order total %d",
				event.Data.Amount, order.Total), 400)
		}

		// A successful payment only moves PLACED -> ACCEPTED. Any other
		// state means this event is late or redundant; accept it idempotently
		// without changing the order.
		if order.Status == orders.StatusPlaced {
			if err := orders.ValidateTransition(order.Status, orders.StatusAccepted); err != nil {
				return err
			}
			ok, err := repo.UpdateStatus(ctx, order.ID, orders.StatusPlaced, orders.StatusAccepted)
			if err != nil {
				return err
			}
			if !ok {
				return common.Conflict(common.CodeConflict,
					"order state changed concurrently during payment")
			}
			if err := repo.AppendEvent(ctx, order.ID, "PAYMENT_SUCCEEDED", map[string]any{
				"event_id": event.ID,
				"amount":   event.Data.Amount,
			}); err != nil {
				return err
			}
			if err := repo.AppendEvent(ctx, order.ID, "STATUS_ACCEPTED", map[string]any{
				"from":              string(orders.StatusPlaced),
				"to":                string(orders.StatusAccepted),
				"actor_role":        "payment_webhook",
				"provider_event_id": event.ID,
			}); err != nil {
				return err
			}
			order.Status = orders.StatusAccepted
		}

		result = &ProcessResult{OrderID: order.ID, Status: string(order.Status)}
		return nil
	})

	if err != nil {
		return nil, err
	}

	if !result.Duplicate && result.Status == string(orders.StatusAccepted) && s.emitter != nil {
		s.emitter.PublishStatus(ctx, result.OrderID, result.Status)
	}
	return result, nil
}

// PayResult is what POST /api/orders/:id/pay returns.
type PayResult struct {
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
	Amount  int    `json:"amount"`
	EventID string `json:"event_id"`
	// Webhook echoes the signed event the mock provider would have sent, so
	// callers can see the exact contract rather than trusting a black box.
	Webhook *WebhookEcho `json:"webhook,omitempty"`
}

// WebhookEcho shows the generated provider event and its signature.
type WebhookEcho struct {
	Header      string `json:"x_signature"`
	RequestBody string `json:"request_body"`
	ProviderURL string `json:"provider_url"`
	Note        string `json:"note"`
}

// PayForOrder settles an order on the customer's behalf.
//
// This is the friendly path for the customer Pay button. It is deliberately
// NOT a shortcut: it builds a real `payment.succeeded` event, signs it with
// the configured provider secret exactly as the mock provider would, and runs
// it through Process — the same code path as POST /api/payments/webhook.
//
// That means every webhook guarantee still holds: amount must match the order
// total, PLACED -> ACCEPTED is the only state change, and a repeat call is
// idempotent on the generated event id.
func (s *Service) PayForOrder(ctx context.Context, orderID string, actor orders.Actor) (*PayResult, error) {
	// Authorise: the customer who owns the order, or an admin.
	repo := orders.NewRepository(s.db)
	order, err := repo.GetOrder(ctx, orderID)
	if err != nil {
		return nil, err
	}
	if actor.Role != string(auth.RoleAdmin) {
		if actor.Role != string(auth.RoleCustomer) || order.CustomerID != actor.UserID {
			return nil, common.Forbidden("you may only pay for your own orders")
		}
	}

	// Already settled? Report that without creating a second payment.
	paid, err := repo.HasSuccessfulPayment(ctx, orderID)
	if err != nil {
		return nil, err
	}
	if paid {
		return &PayResult{
			OrderID: order.ID,
			Status:  string(order.Status),
			Amount:  order.Total,
			EventID: "",
		}, nil
	}

	// Build the event exactly as the mock payment provider would.
	now := time.Now().UTC()
	event := WebhookEvent{
		ID:   "evt_pay_" + order.ID,
		Type: TypeSucceeded,
		Data: WebhookData{OrderID: order.ID, Amount: order.Total},
	}
	rawBody, err := json.Marshal(event)
	if err != nil {
		return nil, common.Internal(err)
	}

	// Sign it with the real provider secret. We go through the real Process
	// so signature verification and all webhook guards are exercised too.
	header := Sign(s.secret, rawBody, now)

	result, err := s.Process(ctx, header, rawBody, now)
	if err != nil {
		return nil, err
	}

	return &PayResult{
		OrderID: result.OrderID,
		Status:  result.Status,
		Amount:  event.Data.Amount,
		EventID: event.ID,
		Webhook: &WebhookEcho{
			Header:      header,
			RequestBody: string(rawBody),
			ProviderURL: "/api/payments/webhook",
			Note: "This is the exact signed webhook the mock provider sends. " +
				"POST it to /api/payments/webhook to settle an order externally.",
		},
	}, nil
}

func statusFor(eventType string) string {
	if eventType == TypeSucceeded {
		return "SUCCEEDED"
	}
	return "FAILED"
}

func (s *Service) inTx(ctx context.Context, fn func(DBTX) error) error {
	if _, ok := s.db.(pgx.Tx); ok {
		return fn(s.db)
	}
	// Use the orders helper's transaction shape for consistency.
	tx, err := beginTx(ctx, s.db)
	if err != nil {
		return err
	}
	defer func() { _ = rollback(ctx, tx) }()
	if err := fn(tx); err != nil {
		return err
	}
	return commit(ctx, tx)
}
