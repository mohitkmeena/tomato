package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/cache"
	"github.com/tomato/tomato/internal/config"
	"github.com/tomato/tomato/internal/database"
	"github.com/tomato/tomato/internal/dispatch"
	"github.com/tomato/tomato/internal/httpserver"
	"github.com/tomato/tomato/internal/orders"
	"github.com/tomato/tomato/internal/payments"
	"github.com/tomato/tomato/internal/riders"
	"github.com/tomato/tomato/internal/support"
	"github.com/tomato/tomato/internal/tracking"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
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

	if err := db.Migrate(ctx, "migrations"); err != nil {
		log.Error("migration failed", "error", err)
		os.Exit(1)
	}
	log.Info("migrations applied")

	rdb, err := cache.New(ctx, cfg)
	if err != nil {
		log.Error("redis connection failed", "error", err)
		os.Exit(1)
	}
	defer rdb.Close()

	issuer := auth.NewTokenIssuer(cfg.JWTSecret, cfg.JWTExpiry)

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
	paySvc := payments.NewService(db.Pool, payments.Options{
		Secret:    cfg.PaymentWebhookSecret,
		Tolerance: cfg.PaymentWebhookTolerance,
		Log:       log,
		Emitter:   pub,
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
	supportSvc := support.NewService(orderSvc, riderSvc, etaCfg, log)
	if cfg.AnthropicAPIKey != "" {
		supportSvc.WithLLM(support.NewAnthropicClient(cfg.AnthropicAPIKey, cfg.AnthropicModel))
		log.Info("support: LLM tool-use loop enabled", "model", cfg.AnthropicModel)
	} else {
		log.Info("support: using deterministic pipeline (ANTHROPIC_API_KEY not set)")
	}

	_ = dispatchSvc // dispatch runs in the worker process

	// Start the Redis -> local subscriber bridge for multi-instance SSE.
	bridgeCtx, bridgeCancel := context.WithCancel(ctx)
	defer bridgeCancel()
	go hub.StartBridge(bridgeCtx)

	// --- HTTP server ---
	router := httpserver.NewRouter(httpserver.Deps{
		Cfg:         cfg,
		DB:          db,
		Redis:       rdb,
		Auth:        issuer,
		Orders:      orderSvc,
		Riders:      riderSvc,
		Payments:    paySvc,
		Support:     supportSvc,
		Tracking:    hub,
		TrackingPub: pub,
		Log:         log,
	})

	srv := &http.Server{
		Addr:         ":" + cfg.HTTPPort,
		Handler:      router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 0, // SSE streams need unlimited write time
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		log.Info("api server listening", "port", cfg.HTTPPort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("server error", "error", err)
			cancel()
		}
	}()

	// --- graceful shutdown ---
	<-ctx.Done()
	log.Info("shutdown signal received")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("graceful shutdown failed", "error", err)
	} else {
		log.Info("server stopped cleanly")
	}
}
