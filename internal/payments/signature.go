package payments

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// SignatureHeader is the header the mock provider sends.
const SignatureHeader = "X-Signature"

// ParsedSignature is a decoded X-Signature header.
type ParsedSignature struct {
	Timestamp time.Time
	V1        []byte
}

// ParseSignature parses `t=<unix seconds>,v1=<hex hmac>`.
func ParseSignature(header string) (*ParsedSignature, error) {
	if header == "" {
		return nil, fmt.Errorf("missing signature header")
	}

	var (
		tRaw  string
		v1Raw string
	)
	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		key, value, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("malformed signature segment %q", part)
		}
		switch strings.TrimSpace(key) {
		case "t":
			tRaw = strings.TrimSpace(value)
		case "v1":
			v1Raw = strings.TrimSpace(value)
		}
	}

	if tRaw == "" || v1Raw == "" {
		return nil, fmt.Errorf("signature header must contain both t and v1")
	}

	secs, err := strconv.ParseInt(tRaw, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid timestamp in signature: %w", err)
	}

	mac, err := hex.DecodeString(v1Raw)
	if err != nil {
		return nil, fmt.Errorf("signature is not valid hex: %w", err)
	}
	if len(mac) != sha256.Size {
		return nil, fmt.Errorf("signature must be %d bytes, got %d", sha256.Size, len(mac))
	}

	return &ParsedSignature{
		Timestamp: time.Unix(secs, 0).UTC(),
		V1:        mac,
	}, nil
}

// ComputeSignature returns the expected hex HMAC for a timestamp and body.
//
// HMAC-SHA256(secret, "<unix seconds>.<raw body>")
func ComputeSignature(secret string, timestamp time.Time, rawBody []byte) string {
	msg := fmt.Sprintf("%d.%s", timestamp.Unix(), rawBody)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(msg))
	return hex.EncodeToString(mac.Sum(nil))
}

// Verify checks the signature in constant time and enforces a freshness window.
//
// Callers must pass the exact raw request body — re-marshalling JSON changes
// byte layout and invalidates the HMAC.
func Verify(secret string, header string, rawBody []byte, now time.Time, tolerance time.Duration) error {
	sig, err := ParseSignature(header)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSignature, err)
	}

	// Reject stale and future-dated timestamps (replay window).
	skew := now.Sub(sig.Timestamp)
	if skew < 0 {
		skew = -skew
	}
	if skew > tolerance {
		return fmt.Errorf("%w: timestamp outside tolerance (%v)", ErrInvalidSignature, skew)
	}

	expectedHex := ComputeSignature(secret, sig.Timestamp, rawBody)
	expected, _ := hex.DecodeString(expectedHex)

	// Constant-time comparison: never leak prefix information to an attacker.
	if !hmac.Equal(expected, sig.V1) {
		return ErrInvalidSignature
	}
	return nil
}

// Sign builds the X-Signature header value for a body at a given time.
// Used by the simulator and tests to act as the payment provider.
func Sign(secret string, rawBody []byte, at time.Time) string {
	return fmt.Sprintf("t=%d,v1=%s", at.Unix(), ComputeSignature(secret, at, rawBody))
}
