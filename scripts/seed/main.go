// Command seed creates the documented test accounts and a small amount of
// working data so the API can be exercised immediately after `docker compose up`.
//
// It uses only the public HTTP API (and the payment webhook), so it exercises
// the same code paths an evaluator would.
//
// Usage:
//
//	BASE_URL=http://localhost:8080 go run ./scripts/seed
//
// Test accounts it creates (passwords are printed and documented in README):
//
//	customer@tomato.test     / TomatoTest123!
//	restaurant@tomato.test   / TomatoTest123!
//	rider@tomato.test        / TomatoTest123!
//	admin@tomato.test        / TomatoTest123!
package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

const password = "TomatoTest123!"

type client struct {
	base string
	http *http.Client
}

func newClient(base string) *client {
	return &client{base: base, http: &http.Client{Timeout: 15 * time.Second}}
}

func (c *client) post(path, token string, body any, hdr map[string]string) (int, []byte, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest("POST", c.base+path, r)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data, nil
}

type authResp struct {
	Token string `json:"token"`
	User  struct {
		ID   string `json:"id"`
		Role string `json:"role"`
	} `json:"user"`
}

func main() {
	base := os.Getenv("BASE_URL")
	if base == "" {
		base = "http://localhost:8080"
	}
	secret := os.Getenv("PAYMENT_WEBHOOK_SECRET")
	if secret == "" {
		secret = "whsec_aiopen_r2_test"
	}

	c := newClient(base)
	fmt.Printf("Seeding Tomato at %s\n\n", base)

	// --- accounts ---------------------------------------------------------
	type account struct {
		role, email     string
		token, entityID string
		extra           map[string]any
	}

	accounts := []account{
		{role: "customer", email: "customer@tomato.test"},
		{role: "restaurant", email: "restaurant@tomato.test", extra: map[string]any{
			"restaurant_name": "Testaurant",
			"lat":             12.9352, "lng": 77.6245,
		}},
		{role: "rider", email: "rider@tomato.test", extra: map[string]any{
			"capacity": 2,
		}},
		{role: "admin", email: "admin@tomato.test"},
	}

	for i := range accounts {
		a := &accounts[i]
		body := map[string]any{
			"email": a.email, "password": password, "role": a.role,
		}
		for k, v := range a.extra {
			body[k] = v
		}

		status, data, err := c.post("/api/auth/register", "", body, nil)
		if err != nil {
			fmt.Fprintf(os.Stderr, "register %s: %v\n", a.email, err)
			os.Exit(1)
		}

		if status == http.StatusConflict {
			// Already seeded: log in instead.
			status, data, err = c.post("/api/auth/login", "", map[string]any{
				"email": a.email, "password": password,
			}, nil)
			if err != nil || status >= 400 {
				fmt.Fprintf(os.Stderr, "login %s failed (%d): %s\n", a.email, status, data)
				os.Exit(1)
			}
			fmt.Printf("  %-11s %s (existing)\n", a.role, a.email)
		} else if status >= 400 {
			fmt.Fprintf(os.Stderr, "register %s failed (%d): %s\n", a.email, status, data)
			os.Exit(1)
		} else {
			fmt.Printf("  %-11s %s (created)\n", a.role, a.email)
		}

		var ar authResp
		if err := json.Unmarshal(data, &ar); err != nil {
			fmt.Fprintf(os.Stderr, "decode %s: %v\n", a.email, err)
			os.Exit(1)
		}
		a.token = ar.Token
		a.entityID = ar.User.ID
	}

	cust := accounts[0]
	rest := accounts[1]
	rider := accounts[2]

	// --- rider online: ping a location ------------------------------------
	if _, _, err := c.post("/api/riders/"+rider.entityID+"/location", rider.token,
		map[string]any{"lat": 12.9352, "lng": 77.6245, "heading": 90, "speed": 15}, nil); err != nil {
		fmt.Fprintf(os.Stderr, "rider ping: %v\n", err)
	}
	fmt.Printf("  rider online at 12.9352,77.6245 (id %s)\n", rider.entityID)

	// --- one order, paid and ready ---------------------------------------
	status, data, err := c.post("/api/orders", cust.token, map[string]any{
		"restaurant_id":     rest.entityID,
		"items":             []map[string]any{{"name": "Margherita Pizza", "quantity": 2, "unit_price": 250}},
		"delivery_location": map[string]any{"lat": 12.9452, "lng": 77.6245},
	}, map[string]string{"Idempotency-Key": "seed-order-1"})
	if err != nil || status >= 400 {
		fmt.Fprintf(os.Stderr, "create order failed (%d): %s\n", status, data)
		os.Exit(1)
	}

	var order struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Total  int    `json:"total"`
	}
	if err := json.Unmarshal(data, &order); err != nil {
		fmt.Fprintf(os.Stderr, "decode order: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("  order %s (%s, total %d)\n", order.ID[:8], order.Status, order.Total)

	// Signed payment webhook. The HMAC must be computed over the exact bytes
	// sent — re-marshalling JSON changes the byte layout and invalidates it,
	// so `raw` is both what we sign and what we transmit.
	raw, _ := json.Marshal(map[string]any{
		"id":   "evt_seed_" + order.ID,
		"type": "payment.succeeded",
		"data": map[string]any{"order_id": order.ID, "amount": order.Total},
	})
	t := time.Now()
	msg := fmt.Sprintf("%d.%s", t.Unix(), raw)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(msg))
	sig := fmt.Sprintf("t=%d,v1=%x", t.Unix(), mac.Sum(nil))

	req, err := http.NewRequest("POST", c.base+"/api/payments/webhook", bytes.NewReader(raw))
	if err != nil {
		fmt.Fprintf(os.Stderr, "payment request: %v\n", err)
		os.Exit(1)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", sig)

	resp, err := c.http.Do(req)
	if err != nil {
		fmt.Fprintf(os.Stderr, "payment: %v\n", err)
		os.Exit(1)
	}
	status = resp.StatusCode
	data, _ = io.ReadAll(resp.Body)
	resp.Body.Close()

	if status >= 400 {
		fmt.Fprintf(os.Stderr, "payment failed (%d): %s\n", status, data)
		os.Exit(1)
	}
	fmt.Printf("  payment settled → ACCEPTED\n")

	if status, data, err := c.post("/api/orders/"+order.ID+"/status", rest.token,
		map[string]any{"status": "READY"}, nil); err != nil || status >= 400 {
		fmt.Fprintf(os.Stderr, "mark ready failed (%d): %s\n", status, data)
	} else {
		fmt.Printf("  restaurant marked READY → dispatch queued\n")
	}

	fmt.Println("\n================= TEST LOGINS =================")
	fmt.Printf("  customer@tomato.test     %s\n", password)
	fmt.Printf("  restaurant@tomato.test   %s\n", password)
	fmt.Printf("  rider@tomato.test        %s\n", password)
	fmt.Printf("  admin@tomato.test        %s\n", password)
	fmt.Println("================================================")
	fmt.Println("API docs: " + base + "/docs")
}
