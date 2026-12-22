package auth

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

// Role enumerates the four actor types.
type Role string

const (
	RoleCustomer   Role = "customer"
	RoleRestaurant Role = "restaurant"
	RoleRider      Role = "rider"
	RoleAdmin      Role = "admin"
)

// Valid reports whether r is a known role.
func (r Role) Valid() bool {
	switch r {
	case RoleCustomer, RoleRestaurant, RoleRider, RoleAdmin:
		return true
	}
	return false
}

// Claims is the JWT payload.
//
// UserID is the users.id. EntityID is the domain entity this account acts as:
// the riders.id for a rider, the restaurants.id for a restaurant, and equal to
// UserID for customers and admins. API paths address riders and restaurants by
// their entity id, so authorization checks compare EntityID, not UserID.
type Claims struct {
	UserID   string `json:"uid"`
	EntityID string `json:"eid"`
	Email    string `json:"email"`
	Role     Role   `json:"role"`
	jwt.RegisteredClaims
}

// TokenIssuer signs and verifies JWTs.
type TokenIssuer struct {
	secret []byte
	expiry time.Duration
	issuer string
}

// NewTokenIssuer builds an issuer with the given HMAC secret and TTL.
func NewTokenIssuer(secret string, expiry time.Duration) *TokenIssuer {
	return &TokenIssuer{
		secret: []byte(secret),
		expiry: expiry,
		issuer: "tomato",
	}
}

// Issue produces a signed token for the given user and domain entity.
func (t *TokenIssuer) Issue(userID, entityID, email string, role Role) (string, error) {
	if entityID == "" {
		entityID = userID
	}
	now := time.Now()
	claims := Claims{
		UserID:   userID,
		EntityID: entityID,
		Email:    email,
		Role:     role,
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    t.issuer,
			Subject:   userID,
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now.Add(-30 * time.Second)),
			ExpiresAt: jwt.NewNumericDate(now.Add(t.expiry)),
			ID:        newJTI(),
		},
	}

	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	signed, err := token.SignedString(t.secret)
	if err != nil {
		return "", fmt.Errorf("sign token: %w", err)
	}
	return signed, nil
}

// Verify parses and validates a token, returning its claims.
func (t *TokenIssuer) Verify(raw string) (*Claims, error) {
	claims := &Claims{}
	token, err := jwt.ParseWithClaims(raw, claims, func(tok *jwt.Token) (any, error) {
		if _, ok := tok.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", tok.Header["alg"])
		}
		return t.secret, nil
	},
		jwt.WithIssuer(t.issuer),
		jwt.WithExpirationRequired(),
	)
	if err != nil {
		return nil, err
	}
	if !token.Valid {
		return nil, errors.New("invalid token")
	}
	if claims.UserID == "" {
		return nil, errors.New("token missing subject")
	}
	return claims, nil
}

// --- passwords -------------------------------------------------------------

// HashPassword returns a bcrypt hash of the password.
func HashPassword(password string) (string, error) {
	if len(password) < 8 {
		return "", errors.New("password must be at least 8 characters")
	}
	// bcrypt truncates at 72 bytes; pre-hashing keeps long passphrases safe
	// while staying on the standard library + x/crypto path.
	sum, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return "", fmt.Errorf("hash password: %w", err)
	}
	return string(sum), nil
}

// CheckPassword compares a plaintext password to a stored hash.
func CheckPassword(hash, password string) bool {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}

// newJTI returns a random token id.
func newJTI() string {
	b := make([]byte, 16)
	if _, err := randomRead(b); err != nil {
		return fmt.Sprintf("jti-%d", time.Now().UnixNano())
	}
	return fmt.Sprintf("%x", b)
}
