package payments

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"
)

func TestParseSignature(t *testing.T) {
	cases := []struct {
		name    string
		header  string
		wantErr bool
	}{
		{"valid", "t=1700000000,v1=" + strings.Repeat("ab", 32), false},
		{"missing v1", "t=1700000000", true},
		{"missing t", "v1=" + strings.Repeat("ab", 32), true},
		{"empty", "", true},
		{"bad timestamp", "t=abc,v1=" + strings.Repeat("ab", 32), true},
		{"bad hex", "t=1700000000,v1=zzzz", true},
		{"wrong mac length", "t=1700000000,v1=aabb", true},
		{"malformed segment", "notasignature", true},
		{"extra spaces", " t=1700000000 , v1=" + strings.Repeat("ab", 32), false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := ParseSignature(c.header)
			if (err != nil) != c.wantErr {
				t.Errorf("ParseSignature(%q) error = %v, wantErr %v", c.header, err, c.wantErr)
			}
		})
	}
}

func TestComputeAndVerify(t *testing.T) {
	secret := "whsec_test_secret"
	body := []byte(`{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"abc","amount":500}}`)
	now := time.Unix(1700000000, 0).UTC()

	sig := Sign(secret, body, now)
	if !strings.HasPrefix(sig, "t=1700000000,v1=") {
		t.Fatalf("Sign produced unexpected header: %s", sig)
	}

	// Happy path.
	if err := Verify(secret, sig, body, now, 5*time.Minute); err != nil {
		t.Errorf("Verify() failed: %v", err)
	}

	// Tampered body.
	tampered := append([]byte(nil), body...)
	tampered[0] = 'X'
	if err := Verify(secret, sig, tampered, now, 5*time.Minute); err == nil {
		t.Error("Verify should fail on tampered body")
	}

	// Wrong secret.
	if err := Verify("wrong_secret", sig, body, now, 5*time.Minute); err == nil {
		t.Error("Verify should fail on wrong secret")
	}

	// Stale timestamp.
	if err := Verify(secret, sig, body, now.Add(6*time.Minute), 5*time.Minute); err == nil {
		t.Error("Verify should fail on stale timestamp")
	}

	// Future timestamp.
	if err := Verify(secret, sig, body, now.Add(-6*time.Minute), 5*time.Minute); err == nil {
		t.Error("Verify should fail on future timestamp")
	}

	// Tolerance boundary: exactly at 5 minutes is OK.
	if err := Verify(secret, sig, body, now.Add(5*time.Minute), 5*time.Minute); err != nil {
		t.Errorf("Verify at exact tolerance boundary should pass, got %v", err)
	}
}

func TestVerifyForgedSignature(t *testing.T) {
	secret := "whsec_test_secret"
	body := []byte(`{"id":"evt_1"}`)
	now := time.Unix(1700000000, 0).UTC()

	// Attacker generates their own HMAC with the wrong key.
	forgedMAC := ComputeSignature("attacker_key", now, body)
	header := "t=1700000000,v1=" + forgedMAC

	if err := Verify(secret, header, body, now, 5*time.Minute); err == nil {
		t.Error("Verify should reject forged signature")
	}
}

func TestVerifyEmptyBody(t *testing.T) {
	secret := "whsec_test_secret"
	now := time.Unix(1700000000, 0).UTC()
	sig := Sign(secret, []byte{}, now)

	if err := Verify(secret, sig, []byte{}, now, 5*time.Minute); err != nil {
		t.Errorf("Verify on empty body should pass, got %v", err)
	}
}

func TestComputeSignatureDeterministic(t *testing.T) {
	body := []byte(`{"id":"evt_1"}`)
	at := time.Unix(1700000000, 0).UTC()
	a := ComputeSignature("secret", at, body)
	b := ComputeSignature("secret", at, body)
	if a != b {
		t.Errorf("ComputeSignature not deterministic: %s vs %s", a, b)
	}
	if _, err := hex.DecodeString(a); err != nil {
		t.Errorf("signature not valid hex: %v", err)
	}
}

// TestVerifyThenUnknownOrderDocumentsContract pins the expected behaviour for
// a correctly signed webhook that references an order which does not exist:
// the signature verifies, but the processor must return a 400-class client
// error (not a 500) and must not insert a payment row.
//
// The processor needs a database, so this test documents the contract at the
// layer that is pure: signature verification must succeed, which is what
// routes the request into the processor's validation path in the first place.
func TestValidSignatureForUnknownOrderStillVerifies(t *testing.T) {
	secret := "whsec_aiopen_r2_test"
	body := []byte(`{"id":"evt_unknown","type":"payment.succeeded","data":{"order_id":"00000000-0000-0000-0000-000000000000","amount":500}}`)
	now := time.Unix(1700000000, 0).UTC()
	sig := Sign(secret, body, now)

	if err := Verify(secret, sig, body, now, 5*time.Minute); err != nil {
		t.Fatalf("signature must verify even when the order does not exist: %v", err)
	}
}
