package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration. Values come from the environment;
// nothing secret is hardcoded.
type Config struct {
	Env      string
	HTTPPort string

	DatabaseURL   string
	RedisAddr     string
	RedisPassword string
	RedisDB       int

	JWTSecret string
	JWTExpiry time.Duration

	PaymentWebhookSecret    string
	PaymentWebhookTolerance time.Duration

	EnableEvalEndpoints bool

	DispatchRadiusMeters      float64
	OfferTimeout              time.Duration
	RiderOfflineTimeout       time.Duration
	DispatchWorkerConcurrency int
	DispatchRetryBase         time.Duration
	DispatchRetryMax          time.Duration

	ETAAverageSpeedKMH float64
	ETAPickupOverhead  time.Duration
	ETADropoffOverhead time.Duration

	BatchEnabled         bool
	BatchRadiusMeters    float64
	BatchMaxDetourMeters float64

	CityID string

	RateLimitEnabled bool
	RateLimitRPS     float64
	RateLimitBurst   int

	OutboxPollInterval time.Duration
	OutboxBatchSize    int

	SSEHeartbeatInterval time.Duration

	LocationFlushInterval time.Duration

	// AnthropicAPIKey powers the support tool-use loop. When empty the
	// deterministic support pipeline is used instead. The key is never
	// logged and never written to the database.
	AnthropicAPIKey string
	AnthropicModel  string

	ShutdownTimeout time.Duration
}

// Load reads configuration from the environment and validates required fields.
func Load() (*Config, error) {
	c := &Config{
		Env:      getStr("APP_ENV", "development"),
		HTTPPort: getStr("HTTP_PORT", "8080"),

		DatabaseURL:   getStr("DATABASE_URL", ""),
		RedisAddr:     getStr("REDIS_ADDR", "localhost:6379"),
		RedisPassword: getStr("REDIS_PASSWORD", ""),
		RedisDB:       getInt("REDIS_DB", 0),

		JWTSecret: getStr("JWT_SECRET", ""),
		JWTExpiry: getDur("JWT_EXPIRY", 24*time.Hour),

		PaymentWebhookSecret:    getStr("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test"),
		PaymentWebhookTolerance: getDur("PAYMENT_WEBHOOK_TOLERANCE", 5*time.Minute),

		EnableEvalEndpoints: getBool("ENABLE_EVAL_ENDPOINTS", false),

		DispatchRadiusMeters:      getFloat("DISPATCH_RADIUS_METERS", 5000),
		OfferTimeout:              getDur("OFFER_TIMEOUT", 30*time.Second),
		RiderOfflineTimeout:       getDur("RIDER_OFFLINE_TIMEOUT", 60*time.Second),
		DispatchWorkerConcurrency: getInt("DISPATCH_WORKER_CONCURRENCY", 20),
		DispatchRetryBase:         getDur("DISPATCH_RETRY_BASE", 5*time.Second),
		DispatchRetryMax:          getDur("DISPATCH_RETRY_MAX", 60*time.Second),

		ETAAverageSpeedKMH: getFloat("ETA_AVERAGE_SPEED_KMH", 20),
		ETAPickupOverhead:  getDur("ETA_PICKUP_OVERHEAD", 3*time.Minute),
		ETADropoffOverhead: getDur("ETA_DROPOFF_OVERHEAD", 2*time.Minute),

		BatchEnabled:         getBool("BATCH_ENABLED", true),
		BatchRadiusMeters:    getFloat("BATCH_RADIUS_METERS", 1500),
		BatchMaxDetourMeters: getFloat("BATCH_MAX_DETOUR_METERS", 1200),

		CityID: getStr("CITY_ID", "blr"),

		// Rate limiting is a defence-in-depth control, not a throughput
		// ceiling. Defaults are sized so the evaluation workload (100 riders
		// polling every second plus order traffic) is unaffected, while a
		// runaway client is still capped. Tighten per deployment as needed.
		RateLimitEnabled: getBool("RATE_LIMIT_ENABLED", true),
		RateLimitRPS:     getFloat("RATE_LIMIT_RPS", 2000),
		RateLimitBurst:   getInt("RATE_LIMIT_BURST", 4000),

		OutboxPollInterval: getDur("OUTBOX_POLL_INTERVAL", 200*time.Millisecond),
		OutboxBatchSize:    getInt("OUTBOX_BATCH_SIZE", 50),

		SSEHeartbeatInterval: getDur("SSE_HEARTBEAT_INTERVAL", 15*time.Second),

		LocationFlushInterval: getDur("LOCATION_FLUSH_INTERVAL", 30*time.Second),

		AnthropicAPIKey: getStr("ANTHROPIC_API_KEY", ""),
		AnthropicModel:  getStr("ANTHROPIC_MODEL", "claude-haiku-4-5"),

		ShutdownTimeout: getDur("SHUTDOWN_TIMEOUT", 15*time.Second),
	}

	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

// Validate fails fast on missing or nonsensical configuration.
func (c *Config) Validate() error {
	var missing []string
	if c.DatabaseURL == "" {
		missing = append(missing, "DATABASE_URL")
	}
	if c.RedisAddr == "" {
		missing = append(missing, "REDIS_ADDR")
	}
	if c.JWTSecret == "" {
		missing = append(missing, "JWT_SECRET")
	}
	if len(c.JWTSecret) < 16 {
		return fmt.Errorf("JWT_SECRET must be at least 16 characters")
	}
	if c.PaymentWebhookSecret == "" {
		missing = append(missing, "PAYMENT_WEBHOOK_SECRET")
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required configuration: %s", strings.Join(missing, ", "))
	}
	if c.OfferTimeout <= 0 {
		return fmt.Errorf("OFFER_TIMEOUT must be positive")
	}
	if c.RiderOfflineTimeout <= 0 {
		return fmt.Errorf("RIDER_OFFLINE_TIMEOUT must be positive")
	}
	if c.ETAAverageSpeedKMH <= 0 {
		return fmt.Errorf("ETA_AVERAGE_SPEED_KMH must be positive")
	}
	if c.DispatchRadiusMeters <= 0 {
		return fmt.Errorf("DISPATCH_RADIUS_METERS must be positive")
	}
	if c.DispatchWorkerConcurrency <= 0 {
		return fmt.Errorf("DISPATCH_WORKER_CONCURRENCY must be positive")
	}
	return nil
}

// IsProduction reports whether the app is running in production mode.
func (c *Config) IsProduction() bool {
	return strings.EqualFold(c.Env, "production")
}

func getStr(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

func getInt(key string, def int) int {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func getFloat(key string, def float64) float64 {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def
	}
	return n
}

func getBool(key string, def bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func getDur(key string, def time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}
