package dispatch

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/hibiken/asynq"
)

// Task type names on the Asynq queue.
const (
	TypeOfferExpire = "offer:expire"
	TypeDispatch    = "dispatch:order"
	TypeOfferNotify = "offer:notify"
)

// OutboxRow is one pending row in the transactional outbox.
type OutboxRow struct {
	ID      int64           `json:"id"`
	Topic   string          `json:"topic"`
	Payload json.RawMessage `json:"payload"`
}

// OutboxRelay drains the dispatch_outbox table into Asynq.
//
// This is what makes READY -> dispatch durable: the outbox row is written in
// the same transaction as the status change, and the relay retries until the
// job reaches Redis. A Redis outage delays dispatch; it never loses it.
type OutboxRelay struct {
	db       DBTX
	client   *asynq.Client
	log      *slog.Logger
	interval time.Duration
	batch    int
}

// NewOutboxRelay builds a relay.
func NewOutboxRelay(db DBTX, client *asynq.Client, log *slog.Logger, interval time.Duration, batch int) *OutboxRelay {
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	if batch <= 0 {
		batch = 50
	}
	return &OutboxRelay{
		db:       db,
		client:   client,
		log:      log,
		interval: interval,
		batch:    batch,
	}
}

// Run polls the outbox until ctx is cancelled.
func (r *OutboxRelay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	r.log.Info("outbox relay started", "interval", r.interval)

	for {
		select {
		case <-ctx.Done():
			r.log.Info("outbox relay stopping")
			return
		case <-ticker.C:
			if err := r.drainOnce(ctx); err != nil {
				r.log.Error("outbox drain failed", "error", err)
			}
		}
	}
}

func (r *OutboxRelay) drainOnce(ctx context.Context) error {
	// FOR UPDATE SKIP LOCKED lets multiple relay instances cooperate without
	// blocking each other or double-delivering.
	rows, err := r.db.Query(ctx, `
		UPDATE dispatch_outbox
		   SET dispatched_at = now(), attempts = attempts + 1
		 WHERE id IN (
			SELECT id FROM dispatch_outbox
			 WHERE dispatched_at IS NULL
			 ORDER BY id
			 LIMIT $1
			 FOR UPDATE SKIP LOCKED
		 )
		RETURNING id, topic, payload`,
		r.batch)
	if err != nil {
		return err
	}
	defer rows.Close()

	var batch []OutboxRow
	for rows.Next() {
		var row OutboxRow
		if err := rows.Scan(&row.ID, &row.Topic, &row.Payload); err != nil {
			return err
		}
		batch = append(batch, row)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	for _, row := range batch {
		if err := r.enqueue(ctx, row); err != nil {
			// Un-send the row so the next poll retries it. This is the
			// at-least-once guarantee; handlers are idempotent.
			_, _ = r.db.Exec(ctx, `
				UPDATE dispatch_outbox
				   SET dispatched_at = NULL
				 WHERE id = $1`, row.ID)
			r.log.Error("failed to enqueue outbox row",
				"id", row.ID, "topic", row.Topic, "error", err)
		}
	}
	return nil
}

func (r *OutboxRelay) enqueue(ctx context.Context, row OutboxRow) error {
	var payload map[string]any
	if err := json.Unmarshal(row.Payload, &payload); err != nil {
		return err
	}

	orderID, _ := payload["order_id"].(string)

	switch row.Topic {
	case "dispatch.order_ready", "dispatch.offer_expired":
		task := asynq.NewTask(TypeDispatch, row.Payload)
		_, err := r.client.Enqueue(task,
			asynq.TaskID(fmt.Sprintf("dispatch:%s:%d", orderID, row.ID)),
			asynq.Retention(24*time.Hour),
		)
		return err

	case "offer:notify":
		task := asynq.NewTask(TypeOfferNotify, row.Payload)
		_, err := r.client.Enqueue(task)
		return err

	default:
		return fmt.Errorf("unknown outbox topic %q", row.Topic)
	}
}
