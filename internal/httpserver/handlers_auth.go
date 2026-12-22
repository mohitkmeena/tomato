package httpserver

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/orders"
)

// DBTX is shared with the orders package.
type DBTX = orders.DBTX

// AuthHandlers serves registration and login.
type AuthHandlers struct {
	db     DBTX
	issuer *auth.TokenIssuer
}

// NewAuthHandlers builds auth handlers.
func NewAuthHandlers(db DBTX, issuer *auth.TokenIssuer) *AuthHandlers {
	return &AuthHandlers{db: db, issuer: issuer}
}

type registerRequest struct {
	Email    string    `json:"email"`
	Password string    `json:"password"`
	Role     auth.Role `json:"role"`
	Name     string    `json:"name"`

	RestaurantName string  `json:"restaurant_name"`
	Lat            float64 `json:"lat"`
	Lng            float64 `json:"lng"`

	Capacity int `json:"capacity"`
}

type authResponse struct {
	Token string      `json:"token"`
	User  userSummary `json:"user"`
}

type userSummary struct {
	ID    string    `json:"id"`
	Email string    `json:"email"`
	Role  auth.Role `json:"role"`
}

// Register creates a user and returns a JWT.
func (h *AuthHandlers) Register(w http.ResponseWriter, r *http.Request) {
	var req registerRequest
	if err := decodeBody(w, r, &req); err != nil {
		common.WriteError(w, err)
		return
	}

	req.Email = strings.ToLower(strings.TrimSpace(req.Email))
	if req.Email == "" || !strings.Contains(req.Email, "@") {
		common.WriteError(w, common.Validation("a valid email is required"))
		return
	}
	if len(req.Password) < 8 {
		common.WriteError(w, common.Validation("password must be at least 8 characters"))
		return
	}
	if !req.Role.Valid() {
		common.WriteError(w, common.Validation("role must be customer, restaurant, rider or admin"))
		return
	}

	hash, err := auth.HashPassword(req.Password)
	if err != nil {
		common.WriteError(w, common.Validation(err.Error()))
		return
	}

	ctx := r.Context()
	var userID, entityID string
	var createdRole auth.Role

	err = inTx(ctx, h.db, func(db DBTX) error {
		if err := db.QueryRow(ctx, `
			INSERT INTO users (email, password_hash, role)
			VALUES ($1, $2, $3)
			RETURNING id, role`,
			req.Email, hash, req.Role,
		).Scan(&userID, &createdRole); err != nil {
			if isUniqueViolation(err) {
				return common.Conflict(common.CodeConflict, "an account with this email already exists")
			}
			return err
		}
		entityID = userID

		switch req.Role {
		case auth.RoleRestaurant:
			if req.RestaurantName == "" {
				return common.Validation("restaurant_name is required for restaurant accounts")
			}
			if !validCoord(req.Lat, req.Lng) {
				return common.Validation("lat and lng must be valid coordinates")
			}
			return db.QueryRow(ctx, `
				INSERT INTO restaurants (user_id, name, latitude, longitude)
				VALUES ($1, $2, $3, $4)
				RETURNING id`,
				userID, req.RestaurantName, req.Lat, req.Lng,
			).Scan(&entityID)

		case auth.RoleRider:
			capacity := req.Capacity
			if capacity <= 0 {
				capacity = 2
			}
			if capacity > 10 {
				return common.Validation("capacity must be between 1 and 10")
			}
			return db.QueryRow(ctx, `
				INSERT INTO riders (user_id, capacity, status)
				VALUES ($1, $2, 'offline')
				RETURNING id`, userID, capacity,
			).Scan(&entityID)
		}
		return nil
	})
	if err != nil {
		common.WriteError(w, err)
		return
	}

	token, err := h.issuer.Issue(userID, entityID, req.Email, createdRole)
	if err != nil {
		common.WriteError(w, common.Internal(err))
		return
	}

	// user.id is the domain entity id (riders.id / restaurants.id), matching
	// what API paths address and what Login returns.
	common.WriteJSON(w, http.StatusCreated, authResponse{
		Token: token,
		User:  userSummary{ID: entityID, Email: req.Email, Role: createdRole},
	})
}

type loginRequest struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

// Login exchanges credentials for a JWT.
func (h *AuthHandlers) Login(w http.ResponseWriter, r *http.Request) {
	var req loginRequest
	if err := decodeBody(w, r, &req); err != nil {
		common.WriteError(w, err)
		return
	}

	req.Email = strings.ToLower(strings.TrimSpace(req.Email))

	var (
		id       string
		hash     string
		role     auth.Role
		entityID string
	)
	err := h.db.QueryRow(r.Context(), `
		SELECT id, password_hash, role FROM users WHERE email = $1`,
		req.Email).Scan(&id, &hash, &role)
	if errors.Is(err, pgx.ErrNoRows) {
		common.WriteError(w, common.Unauthenticated("invalid email or password"))
		return
	}
	if err != nil {
		common.WriteError(w, common.Internal(err))
		return
	}
	if !auth.CheckPassword(hash, req.Password) {
		common.WriteError(w, common.Unauthenticated("invalid email or password"))
		return
	}

	// Resolve the domain entity id so ownership checks can compare against
	// the id used in API paths.
	entityID = id
	switch role {
	case auth.RoleRestaurant:
		_ = h.db.QueryRow(r.Context(),
			`SELECT id FROM restaurants WHERE user_id = $1`, id).Scan(&entityID)
	case auth.RoleRider:
		_ = h.db.QueryRow(r.Context(),
			`SELECT id FROM riders WHERE user_id = $1`, id).Scan(&entityID)
	}

	token, err := h.issuer.Issue(id, entityID, req.Email, role)
	if err != nil {
		common.WriteError(w, common.Internal(err))
		return
	}

	common.WriteJSON(w, http.StatusOK, authResponse{
		Token: token,
		User:  userSummary{ID: entityID, Email: req.Email, Role: role},
	})
}

// --- helpers ---------------------------------------------------------------

func validCoord(lat, lng float64) bool {
	return (common.LatLng{Lat: lat, Lng: lng}).Valid()
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23505"
	}
	return strings.Contains(err.Error(), "duplicate key") ||
		strings.Contains(err.Error(), "23505")
}

// inTx runs fn inside a transaction when db is a pool, or inline when it is
// already a transaction.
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
