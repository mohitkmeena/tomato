package tracking

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/tomato/tomato/internal/cache"
	"github.com/tomato/tomato/internal/common"
)

// Event is one SSE message.
type Event struct {
	Name string    `json:"-"`
	Data any       `json:"data"`
	At   time.Time `json:"at"`
}

// Hub distributes tracking events to SSE subscribers via Redis Pub/Sub.
//
// Redis Pub/Sub is the right tool here: tracking is ephemeral, and a client
// that reconnects gets a fresh snapshot from the API. Streams would add
// durability we do not need.
type Hub struct {
	rdb  *cache.Redis
	log  *slog.Logger
	subs map[string]map[chan Event]struct{}
	mu   sync.RWMutex
}

// NewHub builds a tracking hub.
func NewHub(rdb *cache.Redis, log *slog.Logger) *Hub {
	if log == nil {
		log = slog.Default()
	}
	return &Hub{
		rdb:  rdb,
		log:  log,
		subs: make(map[string]map[chan Event]struct{}),
	}
}

// Subscribe registers interest in an order's events. The returned channel is
// closed when the context is cancelled.
func (h *Hub) Subscribe(ctx context.Context, orderID string) (<-chan Event, func()) {
	ch := make(chan Event, 32)

	h.mu.Lock()
	if h.subs[orderID] == nil {
		h.subs[orderID] = make(map[chan Event]struct{})
	}
	h.subs[orderID][ch] = struct{}{}
	h.mu.Unlock()

	unsub := func() {
		h.mu.Lock()
		if set, ok := h.subs[orderID]; ok {
			delete(set, ch)
			if len(set) == 0 {
				delete(h.subs, orderID)
			}
		}
		h.mu.Unlock()
	}

	go func() {
		<-ctx.Done()
		unsub()
		// Drain and close safely.
		h.mu.Lock()
		defer h.mu.Unlock()
		close(ch)
	}()

	return ch, unsub
}

// Publish sends an event through Redis Pub/Sub. Local subscribers receive it
// via the bridge, never directly.
//
// Delivering exactly one path is deliberate: fanning out both locally and
// through the bridge would send every event to a local subscriber twice.
func (h *Hub) Publish(ctx context.Context, orderID, event string, data any) {
	if h.rdb == nil {
		// No Redis: fall back to local-only fanout so tracking still works
		// in a single-process setup.
		h.deliverLocal(orderID, Event{Name: event, Data: data, At: time.Now().UTC()})
		return
	}
	now := time.Now().UTC()
	payload, err := json.Marshal(map[string]any{
		"event": event,
		"data":  data,
		"at":    now,
	})
	if err != nil {
		return
	}
	h.rdb.Client.Publish(ctx, cache.OrderChannel(orderID), payload)
}

// StartBridge consumes Redis Pub/Sub and fans events into local subscribers.
// Every API instance runs one bridge, so a client can land on any replica.
func (h *Hub) StartBridge(ctx context.Context) {
	if h.rdb == nil {
		return
	}

	// A psubscribe on order:* covers every order without a per-order
	// subscription lifecycle.
	pubsub := h.rdb.Client.PSubscribe(ctx, "order:*")
	defer pubsub.Close()

	ch := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			orderID := msg.Channel[len("order:"):]
			var envelope struct {
				Event string          `json:"event"`
				Data  json.RawMessage `json:"data"`
				At    time.Time       `json:"at"`
			}
			if err := json.Unmarshal([]byte(msg.Payload), &envelope); err != nil {
				continue
			}
			h.deliverLocal(orderID, Event{
				Name: envelope.Event,
				Data: json.RawMessage(envelope.Data),
				At:   envelope.At,
			})
		}
	}
}

func (h *Hub) deliverLocal(orderID string, evt Event) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for ch := range h.subs[orderID] {
		select {
		case ch <- evt:
		default:
		}
	}
}

// --- concrete publishers ---------------------------------------------------

// TrackingPublisher implements the order/rider event interfaces.
type TrackingPublisher struct {
	hub *Hub
	rdb *cache.Redis
	eta ETAConfig
	log *slog.Logger
}

// NewPublisher builds a tracking publisher.
func NewPublisher(hub *Hub, rdb *cache.Redis, eta ETAConfig, log *slog.Logger) *TrackingPublisher {
	return &TrackingPublisher{hub: hub, rdb: rdb, eta: eta, log: log}
}

// PublishStatus emits a status event.
func (p *TrackingPublisher) PublishStatus(ctx context.Context, orderID, status string) {
	p.hub.Publish(ctx, orderID, "status", map[string]any{"status": status})
}

// PublishAssignment emits an assignment event and binds the rider to the
// order so subsequent GPS pings can be routed to the right stream.
func (p *TrackingPublisher) PublishAssignment(ctx context.Context, orderID, riderID string) {
	p.BindRiderOrder(ctx, riderID, orderID)
	p.hub.Publish(ctx, orderID, "assignment", map[string]any{
		"rider_id": riderID,
		"status":   "ASSIGNED",
	})
}

// PublishLocation emits a location event and recomputes the ETA.
//
// This runs on the hot path (every GPS ping). It uses the payload it was
// handed and a cached drop-off coordinate — no database access.
func (p *TrackingPublisher) PublishLocation(ctx context.Context, riderID string, lat, lng float64, at time.Time) {
	orderID, ok := p.orderForRider(ctx, riderID)
	if !ok {
		return
	}

	p.hub.Publish(ctx, orderID, "location", map[string]any{
		"rider_id":  riderID,
		"lat":       lat,
		"lng":       lng,
		"timestamp": at.UTC(),
	})

	p.publishETA(ctx, orderID, riderID, common.LatLng{Lat: lat, Lng: lng})
}

func (p *TrackingPublisher) publishETA(ctx context.Context, orderID, riderID string, rider common.LatLng) {
	drop, ok := p.dropoff(ctx, orderID)
	if !ok {
		return
	}
	// After pickup we do not add the pickup overhead again.
	status := p.orderStatus(ctx, orderID)
	eta := ComputeETA(p.eta, rider, drop, status != "PICKED_UP" && status != "DELIVERED")
	mins := ETASeconds(eta)

	if p.rdb != nil {
		p.rdb.Client.Set(ctx, cache.OrderETAKey(orderID), mins, cache.TTLOrderETA)
	}

	p.hub.Publish(ctx, orderID, "eta", map[string]any{
		"eta_minutes": mins,
		"rider_id":    riderID,
		"basis":       "straight_line_estimate",
	})
}

// orderForRider resolves which order a rider is currently delivering.
func (p *TrackingPublisher) orderForRider(ctx context.Context, riderID string) (string, bool) {
	if p.rdb == nil {
		return "", false
	}
	orderID, err := p.rdb.Client.Get(ctx, "rider:order:"+riderID).Result()
	if err != nil || orderID == "" {
		return "", false
	}
	return orderID, true
}

func (p *TrackingPublisher) dropoff(ctx context.Context, orderID string) (common.LatLng, bool) {
	if p.rdb == nil {
		return common.LatLng{}, false
	}
	vals, err := p.rdb.Client.HGetAll(ctx, cache.OrderDropKey(orderID)).Result()
	if err != nil || len(vals) == 0 {
		return common.LatLng{}, false
	}
	pnt := common.LatLng{}
	fmt.Sscanf(vals["lat"], "%f", &pnt.Lat)
	fmt.Sscanf(vals["lng"], "%f", &pnt.Lng)
	return pnt, true
}

func (p *TrackingPublisher) orderStatus(ctx context.Context, orderID string) string {
	if p.rdb == nil {
		return ""
	}
	s, err := p.rdb.Client.HGet(ctx, cache.OrderSnapKey(orderID), "status").Result()
	if err != nil {
		return ""
	}
	return s
}

// BindRiderOrder records which order a rider is delivering so location pings
// can be routed without a database lookup.
func (p *TrackingPublisher) BindRiderOrder(ctx context.Context, riderID, orderID string) {
	if p.rdb == nil {
		return
	}
	p.rdb.Client.Set(ctx, "rider:order:"+riderID, orderID, 2*time.Hour)
}

// CacheOrderDropoff stores the drop-off coordinate for ETA recalculation.
func (p *TrackingPublisher) CacheOrderDropoff(ctx context.Context, orderID string, lat, lng float64) {
	if p.rdb == nil {
		return
	}
	p.rdb.Client.HSet(ctx, cache.OrderDropKey(orderID), map[string]any{
		"lat": lat, "lng": lng,
	})
	p.rdb.Client.Expire(ctx, cache.OrderDropKey(orderID), 4*time.Hour)
}

// CacheOrderSnapshot stores the fields tracking needs without hitting Postgres.
func (p *TrackingPublisher) CacheOrderSnapshot(ctx context.Context, orderID, status string, total int) {
	if p.rdb == nil {
		return
	}
	p.rdb.Client.HSet(ctx, cache.OrderSnapKey(orderID), map[string]any{
		"status": status,
		"total":  total,
	})
	p.rdb.Client.Expire(ctx, cache.OrderSnapKey(orderID), cache.TTLOrderSnapshot)
}

// PublishOrderCreated caches the drop-off coordinate so ETA recalculation on
// the location hot path never needs a database read.
func (p *TrackingPublisher) PublishOrderCreated(ctx context.Context, orderID string, status string, total int, lat, lng float64) {
	p.CacheOrderDropoff(ctx, orderID, lat, lng)
	p.CacheOrderSnapshot(ctx, orderID, status, total)
}

// PublishStatusWithSnapshot emits a status event and refreshes the cached
// snapshot so subsequent reads stay accurate.
func (p *TrackingPublisher) PublishStatusWithSnapshot(ctx context.Context, orderID, status string, total int) {
	p.CacheOrderSnapshot(ctx, orderID, status, total)
	p.PublishStatus(ctx, orderID, status)
}
