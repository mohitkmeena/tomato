package eval

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/cache"
	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/orders"
)

// Handlers serves the evaluation test hooks.
//
// These endpoints create real database records and real JWT tokens so the
// automated grader can drive the system. They are disabled unless
// ENABLE_EVAL_ENDPOINTS=true.
type Handlers struct {
	db     DBTX
	rdb    *cache.Redis
	issuer *auth.TokenIssuer
	log    *slog.Logger
}

// DBTX is satisfied by *pgxpool.Pool and pgx.Tx.
type DBTX = orders.DBTX

// NewHandlers builds eval handlers.
func NewHandlers(db DBTX, rdb *cache.Redis, issuer *auth.TokenIssuer, log *slog.Logger) *Handlers {
	if log == nil {
		log = slog.Default()
	}
	return &Handlers{db: db, rdb: rdb, issuer: issuer, log: log}
}

type actorsRequest struct {
	Riders        int      `json:"riders"`
	Restaurants   int      `json:"restaurants"`
	Customers     int      `json:"customers"`
	Near          *nearBox `json:"near"`
	RiderCapacity int      `json:"rider_capacity"`
}

type nearBox struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

type actor struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity,omitempty"`
}

type actorsResponse struct {
	Riders      []actor `json:"riders"`
	Restaurants []actor `json:"restaurants"`
	Customers   []actor `json:"customers"`
}

// Actors handles POST /api/eval/actors.
//
// Exact contract:
//
//	Request:  {"riders":n,"restaurants":n,"customers":n,"near":{"lat","lng"},"rider_capacity":n}
//	Response: {"riders":[{"id","token","capacity"}],"restaurants":[{"id","token"}],"customers":[{"id","token"}]}
func (h *Handlers) Actors(w http.ResponseWriter, r *http.Request) {
	var req actorsRequest
	if err := common.DecodeBody(w, r, &req); err != nil {
		common.WriteError(w, err)
		return
	}

	if req.Riders < 0 || req.Restaurants < 0 || req.Customers < 0 {
		common.WriteError(w, common.Validation("actor counts must not be negative"))
		return
	}
	if req.Riders > 500 || req.Restaurants > 100 || req.Customers > 1000 {
		common.WriteError(w, common.Validation("actor counts exceed maximum allowed"))
		return
	}
	if req.RiderCapacity <= 0 {
		req.RiderCapacity = 2
	}
	if req.RiderCapacity > 10 {
		common.WriteError(w, common.Validation("rider_capacity must be between 1 and 10"))
		return
	}
	if req.Near == nil {
		req.Near = &nearBox{Lat: 12.9352, Lng: 77.6245}
	}
	if !(common.LatLng{Lat: req.Near.Lat, Lng: req.Near.Lng}).Valid() {
		common.WriteError(w, common.Validation("near is not a valid coordinate"))
		return
	}

	ctx := r.Context()
	resp := actorsResponse{
		Riders:      make([]actor, 0, req.Riders),
		Restaurants: make([]actor, 0, req.Restaurants),
		Customers:   make([]actor, 0, req.Customers),
	}

	err := inTx(ctx, h.db, func(db DBTX) error {
		// Riders
		for i := 0; i < req.Riders; i++ {
			a, err := h.createRider(ctx, db, req.RiderCapacity)
			if err != nil {
				return err
			}
			resp.Riders = append(resp.Riders, *a)
		}
		// Restaurants
		for i := 0; i < req.Restaurants; i++ {
			a, err := h.createRestaurant(ctx, db, req.Near)
			if err != nil {
				return err
			}
			resp.Restaurants = append(resp.Restaurants, *a)
		}
		// Customers
		for i := 0; i < req.Customers; i++ {
			a, err := h.createCustomer(ctx, db)
			if err != nil {
				return err
			}
			resp.Customers = append(resp.Customers, *a)
		}
		return nil
	})
	if err != nil {
		common.WriteError(w, err)
		return
	}

	// Populate Redis GEO with rider positions near the given coordinate.
	if h.rdb != nil {
		pipe := h.rdb.Client.Pipeline()
		for _, rd := range resp.Riders {
			lat := req.Near.Lat + (rand.Float64()-0.5)*0.01
			lng := req.Near.Lng + (rand.Float64()-0.5)*0.01
			pipe.GeoAdd(ctx, h.rdb.GeoKey(), &redis.GeoLocation{
				Name:      rd.ID,
				Longitude: lng,
				Latitude:  lat,
			})
			pipe.HSet(ctx, cache.RiderLocKey(rd.ID), map[string]any{
				"lat": lat, "lng": lng, "heading": 0, "speed": 0,
				"ts": timeNowMilli(),
			})
			pipe.Expire(ctx, cache.RiderLocKey(rd.ID), cache.TTLLocation)
			pipe.Set(ctx, cache.RiderLastSeenKey(rd.ID), timeNowMilli(), cache.TTLLocation)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			h.log.Error("eval: populate rider geo", "error", err)
		}
	}

	common.WriteJSON(w, http.StatusOK, resp)
}

// --- creators --------------------------------------------------------------

func (h *Handlers) createRider(ctx context.Context, db DBTX, capacity int) (*actor, error) {
	email := evalEmail("rider")
	hash := "!" // unusable password; eval actors authenticate via token

	var userID, riderID string
	err := db.QueryRow(ctx, `
		INSERT INTO users (email, password_hash, role)
		VALUES ($1, $2, 'rider')
		RETURNING id`, email, hash).Scan(&userID)
	if err != nil {
		return nil, err
	}

	err = db.QueryRow(ctx, `
		INSERT INTO riders (user_id, capacity, status)
		VALUES ($1, $2, 'online')
		RETURNING id`, userID, capacity).Scan(&riderID)
	if err != nil {
		return nil, err
	}

	token, err := h.issuer.Issue(userID, riderID, email, auth.RoleRider)
	if err != nil {
		return nil, err
	}
	return &actor{ID: riderID, Token: token, Capacity: capacity}, nil
}

func (h *Handlers) createRestaurant(ctx context.Context, db DBTX, near *nearBox) (*actor, error) {
	email := evalEmail("rest")
	hash := "!"

	var userID, restID string
	err := db.QueryRow(ctx, `
		INSERT INTO users (email, password_hash, role)
		VALUES ($1, $2, 'restaurant')
		RETURNING id`, email, hash).Scan(&userID)
	if err != nil {
		return nil, err
	}

	lat := near.Lat + (rand.Float64()-0.5)*0.01
	lng := near.Lng + (rand.Float64()-0.5)*0.01

	err = db.QueryRow(ctx, `
		INSERT INTO restaurants (user_id, name, latitude, longitude)
		VALUES ($1, $2, $3, $4)
		RETURNING id`, userID, "Eval Restaurant", lat, lng).Scan(&restID)
	if err != nil {
		return nil, err
	}

	token, err := h.issuer.Issue(userID, restID, email, auth.RoleRestaurant)
	if err != nil {
		return nil, err
	}
	return &actor{ID: restID, Token: token}, nil
}

func (h *Handlers) createCustomer(ctx context.Context, db DBTX) (*actor, error) {
	email := evalEmail("cust")
	hash := "!"

	var userID string
	err := db.QueryRow(ctx, `
		INSERT INTO users (email, password_hash, role)
		VALUES ($1, $2, 'customer')
		RETURNING id`, email, hash).Scan(&userID)
	if err != nil {
		return nil, err
	}

	token, err := h.issuer.Issue(userID, userID, email, auth.RoleCustomer)
	if err != nil {
		return nil, err
	}
	return &actor{ID: userID, Token: token}, nil
}

func evalEmail(prefix string) string {
	return fmt.Sprintf("eval-%s-%d@test.local", prefix, timeNowMilliNano())
}

// inTx runs fn inside a transaction when db supports it.
func inTx(ctx context.Context, db DBTX, fn func(DBTX) error) error {
	type txStarter interface {
		BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
	}
	if ts, ok := db.(txStarter); ok {
		tx, err := ts.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if err := fn(tx); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	return fn(db)
}
