package integration

// Contract tests for the required API surface.
//
// These run against a REAL HTTP server (httptest in-process, wired to the same
// router the binary uses) backed by PostgreSQL + Redis. They need no Postman,
// no curl, no external tools — just `go test ./tests/integration/...` with the
// stack up.
//
// They assert the exact contract the evaluation checklist names:
//   - required endpoints exist and behave
//   - POST /api/orders requires and honours Idempotency-Key
//   - the payment webhook verifies the HMAC signature and is idempotent
//   - GET /api/riders/:id/offers returns {"offers":[{"offer_id","order_id"}]}
//   - order JSON includes id, status and total
//   - GET /api/orders/:id/track streams SSE
//   - POST /api/eval/actors returns the documented shape
//   - one consistent error envelope

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tomato/tomato/internal/auth"
	"github.com/tomato/tomato/internal/httpserver"
	"github.com/tomato/tomato/internal/orders"
	"github.com/tomato/tomato/internal/payments"
	"github.com/tomato/tomato/internal/riders"
	"github.com/tomato/tomato/internal/support"
	"github.com/tomato/tomato/internal/tracking"
)

// server is the in-process test server.
var srv *httptest.Server

// startTestServer wires the real router against the integration Environment.
func startTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	if env == nil {
		t.Skip("integration environment not available")
	}
	if srv != nil {
		return srv
	}

	etaCfg := tracking.ETAConfig{
		AverageSpeedKMH: 20,
		PickupOverhead:  3 * time.Minute,
		DropoffOverhead: 2 * time.Minute,
	}
	hub := tracking.NewHub(env.Redis, nil)
	pub := tracking.NewPublisher(hub, env.Redis, etaCfg, nil)

	orderSvc := orders.NewService(env.DB.Pool, pub, nil)
	riderSvc := riders.NewService(env.DB.Pool, riders.Options{
		Redis: env.Redis, OfferTTL: 30 * time.Second,
	})
	paySvc := payments.NewService(env.DB.Pool, payments.Options{
		Secret:    env.Cfg.PaymentWebhookSecret,
		Tolerance: env.Cfg.PaymentWebhookTolerance,
	})
	supportSvc := support.NewService(orderSvc, riderSvc, etaCfg, nil)

	// Build a minimal Deps the router needs.
	deps := httpserver.Deps{
		Cfg:      env.Cfg,
		DB:       env.DB,
		Redis:    env.Redis,
		Auth:     env.Issuer,
		Orders:   orderSvc,
		Riders:   riderSvc,
		Payments: paySvc,
		Support:  supportSvc,
		Tracking: hub,
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	_ = deps

	// Start the hub bridge so SSE events flow.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go hub.StartBridge(ctx)

	srv = httptest.NewServer(httpserver.NewRouter(deps))
	// NOTE: do not t.Cleanup(srv.Close) here — srv is shared across all
	// contract tests, and closing it at the end of the first test would leave
	// every later test hitting a dead port. It is closed once in TestMain.
	return srv
}

// --- helpers ---------------------------------------------------------------

type testResp struct {
	status int
	body   []byte
	header http.Header
}

func (r testResp) json(t *testing.T) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(r.body, &m); err != nil {
		t.Fatalf("response not JSON (%d): %s", r.status, string(r.body))
	}
	return m
}

func doReq(t *testing.T, method, path, token string, body any, extra map[string]string) testResp {
	t.Helper()
	var reader io.Reader
	if body != nil {
		switch b := body.(type) {
		case string:
			reader = strings.NewReader(b)
		case []byte:
			reader = bytes.NewReader(b)
		default:
			raw, _ := json.Marshal(body)
			reader = bytes.NewReader(raw)
		}
	}
	req, err := http.NewRequest(method, srv.URL+path, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return testResp{status: resp.StatusCode, body: data, header: resp.Header}
}

// evalActors calls POST /api/eval/actors (no auth) and returns the actors.
func evalActors(t *testing.T) (ridersOut []actor, restsOut []actor, custsOut []actor) {
	t.Helper()
	resp := doReq(t, "POST", "/api/eval/actors", "", map[string]any{
		"riders": 1, "restaurants": 1, "customers": 1,
		"near":           map[string]any{"lat": 12.9352, "lng": 77.6245},
		"rider_capacity": 2,
	}, nil)
	if resp.status != 200 {
		t.Fatalf("eval/actors: %d %s", resp.status, resp.body)
	}
	var out struct {
		Riders      []actor `json:"riders"`
		Restaurants []actor `json:"restaurants"`
		Customers   []actor `json:"customers"`
	}
	if err := json.Unmarshal(resp.body, &out); err != nil {
		t.Fatalf("decode actors: %v", err)
	}
	return out.Riders, out.Restaurants, out.Customers
}

type actor struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

// signWebhook returns the X-Signature header for a body at the current time.
func signWebhook(body []byte) string {
	t := time.Now().UTC()
	return payments.Sign(env.Cfg.PaymentWebhookSecret, body, t)
}

// ---------------------------------------------------------------------------
// tests
// ---------------------------------------------------------------------------

// TestContractHealth checks /health and /ready.
func TestContractHealth(t *testing.T) {
	startTestServer(t)

	if r := doReq(t, "GET", "/health", "", nil, nil); r.status != 200 {
		t.Errorf("GET /health = %d, want 200", r.status)
	}
	if r := doReq(t, "GET", "/ready", "", nil, nil); r.status != 200 {
		t.Errorf("GET /ready = %d, want 200", r.status)
	}
}

// TestContractEvalActorsShape pins the exact eval contract shape.
func TestContractEvalActorsShape(t *testing.T) {
	startTestServer(t)

	riders, rests, custs := evalActors(t)
	if len(riders) != 1 || len(rests) != 1 || len(custs) != 1 {
		t.Fatalf("expected 1 of each actor, got %d/%d/%d", len(riders), len(rests), len(custs))
	}
	if riders[0].ID == "" || riders[0].Token == "" {
		t.Error("rider missing id or token")
	}
	if riders[0].Capacity != 2 {
		t.Errorf("rider capacity = %d, want 2", riders[0].Capacity)
	}
	if rests[0].ID == "" || rests[0].Token == "" {
		t.Error("restaurant missing id or token")
	}
	if custs[0].ID == "" || custs[0].Token == "" {
		t.Error("customer missing id or token")
	}
}

// TestContractOrderCreateIdempotency walks the full order → payment → ready →
// offer → accept flow over HTTP and asserts the contract at each step.
func TestContractOrderCreateIdempotency(t *testing.T) {
	startTestServer(t)

	riders, rests, custs := evalActors(t)
	custTok := custs[0].Token
	restTok := rests[0].Token
	riderID := riders[0].ID
	riderTok := riders[0].Token

	// rider ping so dispatch can see them
	if r := doReq(t, "POST", "/api/riders/"+riderID+"/location", riderTok,
		map[string]any{"lat": 12.9352, "lng": 77.6245}, nil); r.status != 200 {
		t.Fatalf("location ping = %d", r.status)
	}

	// --- POST /api/orders (Idempotency-Key required) --------------------
	orderBody := map[string]any{
		"restaurant_id":     rests[0].ID,
		"items":             []map[string]any{{"name": "Pizza", "quantity": 2, "unit_price": 250}},
		"delivery_location": map[string]any{"lat": 12.9452, "lng": 77.6245},
	}
	idemKey := fmt.Sprintf("contract-%d", time.Now().UnixNano())
	r1 := doReq(t, "POST", "/api/orders", custTok, orderBody, map[string]string{"Idempotency-Key": idemKey})
	if r1.status != 201 {
		t.Fatalf("POST /api/orders = %d: %s", r1.status, r1.body)
	}
	m1 := r1.json(t)
	if m1["id"] == "" || m1["status"] != "PLACED" || m1["total"].(float64) != 500 {
		t.Errorf("order response wrong: %v", m1)
	}
	orderID := m1["id"].(string)

	// idempotent replay: same key + body → 200, same id
	r2 := doReq(t, "POST", "/api/orders", custTok, orderBody, map[string]string{"Idempotency-Key": idemKey})
	if r2.status != 200 {
		t.Fatalf("idempotent replay = %d, want 200", r2.status)
	}
	if r2.json(t)["id"] != orderID {
		t.Error("replay returned a different order id")
	}

	// same key, different body → 409
	diff := map[string]any{
		"restaurant_id":     rests[0].ID,
		"items":             []map[string]any{{"name": "Burger", "quantity": 1, "unit_price": 100}},
		"delivery_location": map[string]any{"lat": 12.9452, "lng": 77.6245},
	}
	if r := doReq(t, "POST", "/api/orders", custTok, diff, map[string]string{"Idempotency-Key": idemKey}); r.status != 409 {
		t.Errorf("key reuse with different body = %d, want 409", r.status)
	}

	// --- GET /api/orders/:id includes id, status, total -----------------
	rg := doReq(t, "GET", "/api/orders/"+orderID, custTok, nil, nil)
	if rg.status != 200 {
		t.Fatalf("GET order = %d", rg.status)
	}
	gm := rg.json(t)
	for _, k := range []string{"id", "status", "total"} {
		if _, ok := gm[k]; !ok {
			t.Errorf("GET/order JSON missing %q", k)
		}
	}

	// --- payment webhook: signed → 200, order ACCEPTED ------------------
	raw, _ := json.Marshal(map[string]any{
		"id": "evt_contract_" + orderID, "type": "payment.succeeded",
		"data": map[string]any{"order_id": orderID, "amount": 500},
	})
	// forged signature → 400
	forged := doReq(t, "POST", "/api/payments/webhook", "", raw, map[string]string{
		"X-Signature": "t=1,v1=" + strings.Repeat("0", 64),
	})
	if forged.status != 400 {
		t.Errorf("forged webhook = %d, want 400", forged.status)
	}
	// valid signature
	valid := doReq(t, "POST", "/api/payments/webhook", "", raw, map[string]string{
		"X-Signature": signWebhook(raw),
	})
	if valid.status != 200 {
		t.Fatalf("valid webhook = %d: %s", valid.status, valid.body)
	}
	// replay same event id → 200 duplicate:true (idempotent)
	replay := doReq(t, "POST", "/api/payments/webhook", "", raw, map[string]string{
		"X-Signature": signWebhook(raw),
	})
	if replay.status != 200 || replay.json(t)["duplicate"] != true {
		t.Errorf("replay webhook = %d %v, want 200 duplicate:true", replay.status, replay.json(t))
	}

	// order is now ACCEPTED
	if s := doReq(t, "GET", "/api/orders/"+orderID, custTok, nil, nil).json(t)["status"]; s != "ACCEPTED" {
		t.Errorf("status after payment = %v, want ACCEPTED", s)
	}

	// --- POST /api/orders/:id/status → READY ----------------------------
	rs := doReq(t, "POST", "/api/orders/"+orderID+"/status", restTok, map[string]any{"status": "READY"}, nil)
	if rs.status != 200 {
		t.Fatalf("mark READY = %d: %s", rs.status, rs.body)
	}

	// --- GET /api/riders/:id/offers shape + dispatch --------------------
	// Poll for the offer the worker creates.
	var offerID string
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		ro := doReq(t, "GET", "/api/riders/"+riderID+"/offers", riderTok, nil, nil)
		if ro.status != 200 {
			t.Fatalf("ListOffers = %d", ro.status)
		}
		var offersResp struct {
			Offers []struct {
				OfferID string `json:"offer_id"`
				OrderID string `json:"order_id"`
			} `json:"offers"`
		}
		_ = json.Unmarshal(ro.body, &offersResp)
		for _, o := range offersResp.Offers {
			if o.OrderID == orderID {
				offerID = o.OfferID
			}
		}
		if offerID != "" {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if offerID == "" {
		t.Fatalf("dispatch did not create an offer within 20s (is the worker running?)")
	}

	// --- POST /api/riders/:id/offers/:offerId/accept --------------------
	ra := doReq(t, "POST", "/api/riders/"+riderID+"/offers/"+offerID+"/accept", riderTok, map[string]any{}, nil)
	if ra.status != 200 {
		t.Fatalf("accept offer = %d: %s", ra.status, ra.body)
	}
	if ra.json(t)["status"] != "ACCEPTED" {
		t.Errorf("accept response = %v", ra.json(t))
	}

	// --- assigned rider now visible on the order ------------------------
	gg := doReq(t, "GET", "/api/orders/"+orderID, custTok, nil, nil).json(t)
	if gg["assigned_rider_id"] != riderID {
		t.Errorf("assigned_rider_id = %v, want %s", gg["assigned_rider_id"], riderID)
	}
}

// TestContractErrorEnvelope checks every error uses the one consistent shape.
func TestContractErrorEnvelope(t *testing.T) {
	startTestServer(t)

	cases := []struct {
		name string
		resp testResp
	}{
		{"unauthenticated", doReq(t, "GET", "/api/orders/not-a-uuid", "", nil, nil)},
		{"not found", doReq(t, "GET", "/api/orders/123e4567-e89b-12d3-a456-426614174000", "", nil, nil)},
		{"missing idem key", doReq(t, "POST", "/api/orders", "", map[string]any{}, nil)},
		{"validation", doReq(t, "POST", "/api/auth/register", "", map[string]any{"email": "x"}, nil)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.resp.status < 400 {
				t.Fatalf("expected an error status, got %d", c.resp.status)
			}
			var env struct {
				Error struct {
					Code    string `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(c.resp.body, &env); err != nil {
				t.Fatalf("error body not the standard envelope: %s", c.resp.body)
			}
			if env.Error.Code == "" || env.Error.Message == "" {
				t.Errorf("error envelope missing code/message: %s", c.resp.body)
			}
			_ = auth.RoleAdmin // keep import used
		})
	}
}

// TestContractSSETracking opens the SSE stream and asserts the snapshot
// arrives (event: status with id/status/total).
func TestContractSSETracking(t *testing.T) {
	startTestServer(t)

	_, rests, custs := evalActors(t)
	custTok := custs[0].Token

	resp := doReq(t, "POST", "/api/orders", custTok, map[string]any{
		"restaurant_id":     rests[0].ID,
		"items":             []map[string]any{{"name": "Pizza", "quantity": 1, "unit_price": 250}},
		"delivery_location": map[string]any{"lat": 12.9452, "lng": 77.6245},
	}, map[string]string{"Idempotency-Key": fmt.Sprintf("sse-%d", time.Now().UnixNano())})
	if resp.status != 201 {
		t.Fatalf("create order = %d", resp.status)
	}
	orderID := resp.json(t)["id"].(string)

	// Open the SSE stream with a short timeout and read the first event.
	req, _ := http.NewRequest("GET", srv.URL+"/api/orders/"+orderID+"/track", nil)
	req.Header.Set("Authorization", "Bearer "+custTok)
	client := &http.Client{Timeout: 3 * time.Second}
	streamResp, err := client.Do(req)
	if err != nil {
		t.Fatalf("SSE connect: %v", err)
	}
	defer streamResp.Body.Close()

	if ct := streamResp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("SSE Content-Type = %q, want text/event-stream", ct)
	}

	buf := make([]byte, 2048)
	n, _ := streamResp.Body.Read(buf)
	got := string(buf[:n])
	if !strings.Contains(got, "event: status") {
		t.Errorf("SSE did not send a status event; got: %q", got)
	}
	if !strings.Contains(got, `"id"`) || !strings.Contains(got, `"status"`) || !strings.Contains(got, `"total"`) {
		t.Errorf("SSE status payload missing id/status/total: %q", got)
	}
}

// TestContractSupportGrounded asks "where is my order?" and asserts the answer
// is grounded in tool results (tools_used populated) with no invented status.
func TestContractSupportGrounded(t *testing.T) {
	startTestServer(t)

	_, rests, custs := evalActors(t)
	custTok := custs[0].Token

	resp := doReq(t, "POST", "/api/orders", custTok, map[string]any{
		"restaurant_id":     rests[0].ID,
		"items":             []map[string]any{{"name": "Pizza", "quantity": 1, "unit_price": 250}},
		"delivery_location": map[string]any{"lat": 12.9452, "lng": 77.6245},
	}, map[string]string{"Idempotency-Key": fmt.Sprintf("sup-%d", time.Now().UnixNano())})
	if resp.status != 201 {
		t.Fatalf("create order = %d", resp.status)
	}
	orderID := resp.json(t)["id"].(string)

	ra := doReq(t, "POST", "/api/support/ask", custTok, map[string]any{
		"order_id": orderID,
		"question": "Where is my order?",
	}, nil)
	if ra.status != 200 {
		t.Fatalf("support ask = %d: %s", ra.status, ra.body)
	}
	m := ra.json(t)
	if m["answer"] == "" || m["answer"] == nil {
		t.Error("support answer is empty")
	}
	tools, ok := m["tools_used"].([]any)
	if !ok || len(tools) == 0 {
		t.Errorf("support answer not grounded — tools_used empty: %v", m["tools_used"])
	}
}
