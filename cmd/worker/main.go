package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/hibiken/asynq"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/cache"
	"github.com/tomato/tomato/internal/config"
	"github.com/tomato/tomato/internal/database"
	"github.com/tomato/tomato/internal/dispatch"
	"github.com/tomato/tomato/internal/orders"
	"github.com/tomato/tomato/internal/payments"
	"github.com/tomato/tomato/internal/riders"
	"github.com/tomato/tomato/internal/support"
	"github.com/tomato/tomato/internal/tracking"
)

func main() {
	level := slog.LevelInfo
	switch strings.ToLower(os.Getenv("LOG_LEVEL")) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: level,
	}))
	slog.SetDefault(log)

	cfg, err := config.Load()
	if err != nil {
		log.Error("configuration error", "error", err)
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(),
		syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// --- dependencies ---
	db, err := database.Connect(ctx, cfg)
	if err != nil {
		log.Error("database connection failed", "error", err)
		os.Exit(1)
	}
	defer db.Close()

	rdb, err := cache.New(ctx, cfg)
	if err != nil {
		log.Error("redis connection failed", "error", err)
		os.Exit(1)
	}
	defer rdb.Close()

	// --- asynq client & server ---
	asynqClient := asynq.NewClient(asynq.RedisClientOpt{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	})
	defer asynqClient.Close()

	asynqServer := asynq.NewServer(
		asynq.RedisClientOpt{
			Addr:     cfg.RedisAddr,
			Password: cfg.RedisPassword,
			DB:       cfg.RedisDB,
		},
		asynq.Config{
			Concurrency: cfg.DispatchWorkerConcurrency,
			Queues: map[string]int{
				"critical": 6,
				"default":  3,
				"low":      1,
			},
			ShutdownTimeout: 30 * time.Second,
			Logger:          newAsynqLogger(log),
		},
	)

	// --- services ---
	etaCfg := tracking.ETAConfig{
		AverageSpeedKMH: cfg.ETAAverageSpeedKMH,
		PickupOverhead:  cfg.ETAPickupOverhead,
		DropoffOverhead: cfg.ETADropoffOverhead,
	}

	hub := tracking.NewHub(rdb, log)
	pub := tracking.NewPublisher(hub, rdb, etaCfg, log)

	orderSvc := orders.NewService(db.Pool, pub, log)
	riderSvc := riders.NewService(db.Pool, riders.Options{
		Redis:    rdb,
		Log:      log,
		Emitter:  pub,
		OfferTTL: cfg.OfferTimeout,
	})
	_ = orderSvc
	_ = riderSvc
	_ = support.NewService(orderSvc, riderSvc, etaCfg, log)
	_ = auth.NewTokenIssuer(cfg.JWTSecret, cfg.JWTExpiry)
	_ = payments.NewService(db.Pool, payments.Options{
		Secret:    cfg.PaymentWebhookSecret,
		Tolerance: cfg.PaymentWebhookTolerance,
		Log:       log,
	})

	dispatchSvc := dispatch.NewService(db.Pool, dispatch.Options{
		Redis:          rdb,
		Log:            log,
		RadiusMeters:   cfg.DispatchRadiusMeters,
		OfferTTL:       cfg.OfferTimeout,
		OfflineTimeout: cfg.RiderOfflineTimeout,
		BatchEnabled:   cfg.BatchEnabled,
		BatchRadius:    cfg.BatchRadiusMeters,
		BatchMaxDetour: cfg.BatchMaxDetourMeters,
	})

	taskHandlers := dispatch.NewTaskHandlers(dispatchSvc, asynqClient, dispatch.TaskOptions{
		Log:       log,
		OfferTTL:  cfg.OfferTimeout,
		RetryBase: cfg.DispatchRetryBase,
		RetryMax:  cfg.DispatchRetryMax,
	})

	mux := asynq.NewServeMux()
	taskHandlers.Register(mux)

	// --- outbox relay ---
	relay := dispatch.NewOutboxRelay(db.Pool, asynqClient, log,
		cfg.OutboxPollInterval, cfg.OutboxBatchSize)

	go relay.Run(ctx)

	// --- offline sweeper (secondary; primary check is at candidate selection) ---
	go offlineSweeper(ctx, db, rdb, log, cfg.RiderOfflineTimeout)

	log.Info("worker starting",
		"concurrency", cfg.DispatchWorkerConcurrency,
		"offer_timeout", cfg.OfferTimeout,
		"dispatch_radius_m", cfg.DispatchRadiusMeters)

	if err := asynqServer.Run(mux); err != nil {
		log.Error("asynq server error", "error", err)
		os.Exit(1)
	}

	log.Info("worker stopped cleanly")
}

// offlineSweeper marks quiet riders offline in Postgres and evicts them from
// the Redis GEO index so stale members cannot crowd out live riders in
// candidate searches. Dispatch never relies on this alone — it checks
// last_seen at candidate selection time.
func offlineSweeper(ctx context.Context, db *database.DB, rdb *cache.Redis, log *slog.Logger, timeout time.Duration) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ids, err := markOffline(ctx, db, timeout)
			if err != nil {
				log.Error("offline sweep failed", "error", err)
				continue
			}
			if len(ids) == 0 {
				continue
			}
			// Evict from GEO so the index does not accumulate dead members.
			if rdb != nil {
				members := make([]any, len(ids))
				for i, id := range ids {
					members[i] = id
				}
				rdb.Client.ZRem(ctx, rdb.GeoKey(), members...)
			}
			log.Info("marked riders offline and evicted from GEO", "count", len(ids))
		}
	}
}

func markOffline(ctx context.Context, db *database.DB, timeout time.Duration) ([]string, error) {
	rows, err := db.Pool.Query(ctx, `
		UPDATE riders
		   SET status = 'offline', updated_at = now()
		 WHERE status <> 'offline'
		   AND (last_seen_at IS NULL OR last_seen_at < now() - $1::interval)
		RETURNING id`,
		timeout.String())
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

// asynqLogger adapts slog to asynq's Logger interface.
type asynqLogger struct {
	log *slog.Logger
}

func newAsynqLogger(log *slog.Logger) *asynqLogger {
	return &asynqLogger{log: log}
}

func (l *asynqLogger) Debug(args ...any) { l.log.Debug("asynq", "args", args) }
func (l *asynqLogger) Info(args ...any)  { l.log.Info("asynq", "args", args) }
func (l *asynqLogger) Warn(args ...any)  { l.log.Warn("asynq", "args", args) }
func (l *asynqLogger) Error(args ...any) { l.log.Error("asynq", "args", args) }
func (l *asynqLogger) Fatal(args ...any) { l.log.Error("asynq fatal", "args", args) }
