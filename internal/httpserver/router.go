package httpserver

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/cache"
	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/config"
	"github.com/tomato/tomato/internal/database"
	"github.com/tomato/tomato/internal/eval"
	"github.com/tomato/tomato/internal/middleware"
	"github.com/tomato/tomato/internal/orders"
	"github.com/tomato/tomato/internal/payments"
	"github.com/tomato/tomato/internal/riders"
	"github.com/tomato/tomato/internal/support"
	"github.com/tomato/tomato/internal/tracking"
)

// Deps carries everything the router needs to build its routes.
type Deps struct {
	Cfg         *config.Config
	DB          *database.DB
	Redis       *cache.Redis
	Auth        *auth.TokenIssuer
	Orders      *orders.Service
	Riders      *riders.Service
	Payments    *payments.Service
	Support     *support.Service
	Tracking    *tracking.Hub
	TrackingPub *tracking.TrackingPublisher
	Log         *slog.Logger
}

// NewRouter assembles the full HTTP router.
func NewRouter(d Deps) http.Handler {
	r := chi.NewRouter()

	// --- global middleware ---
	r.Use(middleware.RequestID)
	r.Use(chimw.RealIP)
	r.Use(middleware.Logger(d.Log))
	r.Use(middleware.Recover(d.Log))
	r.Use(middleware.CORS("*"))
	r.Use(middleware.RequestBodyLimit(1 << 20)) // 1 MiB request cap

	// Per-IP token bucket. Disabled unless RATE_LIMIT_ENABLED=true.
	if d.Cfg.RateLimitEnabled {
		r.Use(RateLimit(d.Cfg.RateLimitRPS, d.Cfg.RateLimitBurst))
	}

	// --- health ---
	r.Get("/health", healthHandler(d))
	r.Get("/ready", readyHandler(d))

	// --- public auth ---
	r.Route("/api/auth", func(r chi.Router) {
		ah := NewAuthHandlers(d.DB.Pool, d.Auth)
		r.Post("/register", ah.Register)
		r.Post("/login", ah.Login)
	})

	// --- payment webhook (no JWT auth; HMAC signature only) ---
	r.Post("/api/payments/webhook", NewPaymentHandlers(d.Payments).Webhook)

	// --- protected API ---
	r.Group(func(r chi.Router) {
		r.Use(middleware.Authenticate(d.Auth))

		// Orders
		oh := NewOrderHandlers(d.Orders)
		r.Post("/api/orders", oh.Create)
		r.Get("/api/orders/{id}", oh.Get)
		r.Post("/api/orders/{id}/status", oh.UpdateStatus)

		// Customer Pay — settles an order by generating + processing a signed
		// provider webhook. Same guarantees as the external webhook path.
		ph := NewPaymentHandlers(d.Payments)
		r.Post("/api/orders/{id}/pay", ph.PayForOrder)

		// Tracking (SSE)
		th := NewTrackingHandlers(
			d.Orders,
			d.Tracking,
			tracking.ETAConfig{
				AverageSpeedKMH: d.Cfg.ETAAverageSpeedKMH,
				PickupOverhead:  d.Cfg.ETAPickupOverhead,
				DropoffOverhead: d.Cfg.ETADropoffOverhead,
			},
			d.Cfg.SSEHeartbeatInterval,
		)
		r.Get("/api/orders/{id}/track", th.Track)

		// Riders
		rh := NewRiderHandlers(d.Riders)
		r.Post("/api/riders/{id}/location", rh.UpdateLocation)
		r.Get("/api/riders/{id}/location", rh.GetLocation)
		r.Get("/api/riders/{id}/offers", rh.ListOffers)
		r.Post("/api/riders/{id}/offers/{offerId}/accept", rh.AcceptOffer)
		r.Post("/api/riders/{id}/offers/{offerId}/reject", rh.RejectOffer)

		// Support
		sh := NewSupportHandlers(d.Support)
		r.Post("/api/support/ask", sh.Ask)

		// Admin
		ah := NewAdminHandlers(d.DB.Pool)
		r.Get("/api/admin/metrics", ah.Metrics)
	})

	// --- evaluation hooks (flag-gated) ---
	if d.Cfg.EnableEvalEndpoints {
		eh := eval.NewHandlers(d.DB.Pool, d.Redis, d.Auth, d.Log)
		r.Post("/api/eval/actors", eh.Actors)
	}

	// --- OpenAPI docs ---
	r.Get("/docs", docsHandler())
	r.Get("/api/openapi.yaml", openapiHandler())

	return r
}

// healthHandler reports process liveness.
func healthHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		common.WriteJSON(w, http.StatusOK, map[string]any{
			"status": "ok",
			"time":   time.Now().UTC(),
		})
	}
}

// readyHandler reports dependency readiness.
func readyHandler(d Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		checks := map[string]string{}

		if err := d.DB.Ping(ctx); err != nil {
			checks["database"] = "error: " + err.Error()
		} else {
			checks["database"] = "ok"
		}

		if d.Redis != nil {
			if err := d.Redis.Ping(ctx); err != nil {
				checks["redis"] = "error: " + err.Error()
			} else {
				checks["redis"] = "ok"
			}
		}

		status := http.StatusOK
		for _, v := range checks {
			if v != "ok" {
				status = http.StatusServiceUnavailable
				break
			}
		}

		common.WriteJSON(w, status, map[string]any{
			"checks": checks,
			"time":   time.Now().UTC(),
		})
	}
}

// docsHandler serves the Swagger UI shell.
func docsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`<!DOCTYPE html>
<html>
<head>
  <title>Tomato API Docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5.11.0/swagger-ui.css" />
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5.11.0/swagger-ui-bundle.js"></script>
  <script>
    SwaggerUIBundle({ url: '/api/openapi.yaml', dom_id: '#swagger-ui' });
  </script>
</body>
</html>`))
	}
}

// openapiHandler serves the OpenAPI YAML spec.
func openapiHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(openapiSpec)
	}
}

// RateLimit wraps a handler with a token-bucket rate limiter.
func RateLimit(rps float64, burst int) func(http.Handler) http.Handler {
	// Simple per-IP token bucket. In production this would use a shared
	// Redis-backed limiter; here it is per-process, which is enough for a
	// single-city deployment.
	type bucket struct {
		tokens float64
		last   time.Time
	}
	buckets := map[string]*bucket{}
	mu := newSemaphore()

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip := r.RemoteAddr
			mu.Lock()
			b, ok := buckets[ip]
			if !ok {
				b = &bucket{tokens: float64(burst), last: time.Now()}
				buckets[ip] = b
			}
			now := time.Now()
			elapsed := now.Sub(b.last).Seconds()
			b.tokens += elapsed * rps
			if b.tokens > float64(burst) {
				b.tokens = float64(burst)
			}
			b.last = now
			if b.tokens < 1 {
				mu.Unlock()
				common.WriteError(w, common.RateLimited())
				return
			}
			b.tokens--
			mu.Unlock()
			next.ServeHTTP(w, r)
		})
	}
}

// semaphore is a tiny mutex wrapper for the rate limiter.
type semaphore struct{ ch chan struct{} }

func newSemaphore() *semaphore {
	return &semaphore{ch: make(chan struct{}, 1)}
}

func (s *semaphore) Lock()   { s.ch <- struct{}{} }
func (s *semaphore) Unlock() { <-s.ch }
