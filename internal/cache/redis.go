package cache

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/tomato/tomato/internal/config"
)

// Redis wraps the client with the key helpers used across modules.
type Redis struct {
	Client *redis.Client
	CityID string
}

// New connects to Redis and verifies the connection.
func New(ctx context.Context, cfg *config.Config) (*Redis, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,

		// Pool sizing follows the same logic as the PG pool: plenty of
		// headroom for the simulator's concurrent location pings.
		PoolSize:        50,
		MinIdleConns:    5,
		ConnMaxIdleTime: 3 * time.Minute,
		DialTimeout:     5 * time.Second,
		ReadTimeout:     3 * time.Second,
		WriteTimeout:    3 * time.Second,
	})

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}

	return &Redis{Client: client, CityID: cfg.CityID}, nil
}

// Close closes the underlying client.
func (r *Redis) Close() error {
	if r == nil || r.Client == nil {
		return nil
	}
	return r.Client.Close()
}

// Ping reports connectivity for readiness probes.
func (r *Redis) Ping(ctx context.Context) error {
	return r.Client.Ping(ctx).Err()
}

// --- key builders -----------------------------------------------------------
//
// Keys are namespaced and versioned so a future schema change does not
// collide with live data. TTLs are applied at write time so keys self-clean.

func (r *Redis) GeoKey() string              { return "riders:geo:" + r.CityID }
func RiderLocKey(riderID string) string      { return "rider:loc:" + riderID }
func RiderLastSeenKey(riderID string) string { return "rider:last_seen:" + riderID }
func RiderProfileKey(riderID string) string  { return "rider:profile:" + riderID }
func RestProfileKey(restID string) string    { return "rest:profile:" + restID }
func OrderSnapKey(orderID string) string     { return "order:snap:" + orderID }
func OrderRespKey(orderID string) string     { return "order:resp:" + orderID }
func OrderDropKey(orderID string) string     { return "order:drop:" + orderID }
func OrderETAKey(orderID string) string      { return "order:eta:" + orderID }
func OrderEventsKey(orderID string) string   { return "order:events:" + orderID }
func OrderDelayKey(orderID string) string    { return "order:delay:" + orderID }
func SupportKey(orderID, intent string) string {
	return "support:" + orderID + ":" + intent
}
func IdemKey(customerID, key string) string { return "idem:" + customerID + ":" + key }
func OrderChannel(orderID string) string    { return "order:" + orderID }
func RiderChannel(riderID string) string    { return "rider:" + riderID }

// --- TTLs ------------------------------------------------------------------

const (
	TTLLocation      = 2 * time.Minute
	TTLShort         = 10 * time.Second
	TTLNegative      = 5 * time.Second
	TTLRestaurant    = time.Hour
	TTLOrderSnapshot = 10 * time.Minute
	TTLOrderResponse = 10 * time.Minute
	TTLOrderETA      = 10 * time.Minute
	TTLOrderEvents   = 30 * time.Minute
	TTLOrderDelay    = 15 * time.Minute
	TTLSupport       = 30 * time.Second
	TTLIdempotency   = 24 * time.Hour
	TTLDispatchCand  = 3 * time.Second
)
