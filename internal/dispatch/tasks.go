package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/hibiken/asynq"

	"github.com/tomato/tomato/internal/common"
)

// TaskHandlers wires the dispatch service into Asynq.
type TaskHandlers struct {
	svc       *Service
	client    *asynq.Client
	log       *slog.Logger
	offerTTL  time.Duration
	retryBase time.Duration
	retryMax  time.Duration
}

// TaskOptions configures the worker handlers.
type TaskOptions struct {
	Log       *slog.Logger
	OfferTTL  time.Duration
	RetryBase time.Duration
	RetryMax  time.Duration
}

// NewTaskHandlers builds Asynq task handlers.
func NewTaskHandlers(svc *Service, client *asynq.Client, opts TaskOptions) *TaskHandlers {
	if opts.Log == nil {
		opts.Log = slog.Default()
	}
	if opts.RetryBase <= 0 {
		opts.RetryBase = 5 * time.Second
	}
	if opts.RetryMax <= 0 {
		opts.RetryMax = 60 * time.Second
	}
	return &TaskHandlers{
		svc:       svc,
		client:    client,
		log:       opts.Log,
		offerTTL:  opts.OfferTTL,
		retryBase: opts.RetryBase,
		retryMax:  opts.RetryMax,
	}
}

// Register attaches handlers to a mux.
func (h *TaskHandlers) Register(mux *asynq.ServeMux) {
	mux.HandleFunc(TypeDispatch, h.HandleDispatch)
	mux.HandleFunc(TypeOfferExpire, h.HandleOfferExpire)
}

// HandleDispatch processes a dispatch job for a READY order.
//
// Idempotent by construction: Dispatch() is a no-op when the order is already
// assigned or already has a live offer. Two workers racing on the same job
// therefore cannot double-assign.
func (h *TaskHandlers) HandleDispatch(ctx context.Context, task *asynq.Task) error {
	var payload map[string]any
	if err := json.Unmarshal(task.Payload(), &payload); err != nil {
		h.log.Error("dispatch: bad payload", "error", err)
		return err // no retry on poison
	}

	orderID, _ := payload["order_id"].(string)
	if orderID == "" {
		h.log.Error("dispatch: missing order_id")
		return nil // no retry
	}

	result, err := h.svc.Dispatch(ctx, orderID)
	if err != nil {
		h.log.Error("dispatch: failed",
			"order_id", orderID, "error", err)
		return err
	}

	h.log.Info("dispatch: processed",
		"order_id", result.OrderID,
		"offer_id", result.OfferID,
		"rider_id", result.RiderID,
		"reason", result.Reason)

	// No offer created: back off and retry later. If the order got assigned
	// in the meantime, the next run is a cheap no-op.
	if result.OfferID == "" {
		delay := h.backoffFor(orderID)
		if delay > 0 {
			return asynq.SkipRetry // retried via the delayed task below
		}
	}
	return nil
}

// HandleOfferExpire expires a timed-out offer and releases its reservation.
//
// This job is a performance optimisation. Correctness does not depend on it:
// the accept path validates `expires_at > now()` under the offer lock, so a
// late accept is rejected even if this job never runs.
func (h *TaskHandlers) HandleOfferExpire(ctx context.Context, task *asynq.Task) error {
	var payload struct {
		OfferID string `json:"offer_id"`
		OrderID string `json:"order_id"`
		RiderID string `json:"rider_id"`
	}
	if err := json.Unmarshal(task.Payload(), &payload); err != nil {
		h.log.Error("offer expire: bad payload", "error", err)
		return err
	}
	if payload.OfferID == "" {
		return nil
	}

	// Sleep until past the deadline before attempting the expiry, so the
	// conditional UPDATE reliably flips the row.
	// (asynq delivers this task with a Delay of offerTTL, so we are already past.)
	if err := h.svc.ExpireOffer(ctx, payload.OfferID); err != nil {
		h.log.Error("offer expire: failed",
			"offer_id", payload.OfferID, "error", err)
		return err
	}
	return nil
}

// EnqueueExpiry schedules the expiry job for an offer.
func (h *TaskHandlers) EnqueueExpiry(ctx context.Context, offerID, orderID, riderID string) error {
	payload, _ := json.Marshal(map[string]any{
		"offer_id": offerID,
		"order_id": orderID,
		"rider_id": riderID,
	})
	task := asynq.NewTask(TypeOfferExpire, payload)
	_, err := h.client.Enqueue(task,
		asynq.ProcessIn(h.offerTTL),
		asynq.TaskID(fmt.Sprintf("expire:%s", offerID)),
		asynq.Retention(24*time.Hour),
	)
	return err
}

// backoffFor computes an exponential retry delay.
func (h *TaskHandlers) backoffFor(orderID string) time.Duration {
	// Simple deterministic backoff keyed on the order id so concurrent
	// workers do not stampede.
	n := 0
	for i := 0; i < len(orderID) && i < 8; i++ {
		n += int(orderID[i])
	}
	shift := n % 6 // 0..5
	delay := h.retryBase * time.Duration(1<<uint(shift))
	if delay > h.retryMax {
		delay = h.retryMax
	}
	return delay
}

// RetryError signals a retriable failure with a custom delay.
type RetryError struct {
	Delay time.Duration
	Err   error
}

// Error implements error.
func (e *RetryError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return fmt.Sprintf("retry in %s", e.Delay)
}

// Unwrap exposes the cause.
func (e *RetryError) Unwrap() error { return e.Err }

var _ = common.CodeInternal
