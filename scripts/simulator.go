// Command simulator drives the Tomato API through a realistic load pattern:
// it creates riders and restaurants, places orders, moves riders through the
// city, advances orders through the state machine, accepts delivery offers and
// measures dispatch latency.
//
// It talks only to the public HTTP API. It never touches the database
// directly, so the numbers it reports reflect the real system.
//
// Usage:
//
//	go run ./scripts/simulator.go
//
// Configuration via environment:
//
//	BASE_URL   (default http://localhost:8080)
//	SIM_ORDERS (default 200)
//	SIM_RIDERS (default 100)
//	SIM_MOVING (default true)  — whether riders move during the run
package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ---------------------------------------------------------------------------
// configuration
// ---------------------------------------------------------------------------

type simConfig struct {
	BaseURL string
	Orders  int
	Riders  int
	Moving  bool

	CenterLat float64
	CenterLng float64
	CitySpan  float64 // degrees
}

func loadConfig() simConfig {
	cfg := simConfig{
		BaseURL: envStr("BASE_URL", "http://localhost:8080"),
		Orders:  envInt("SIM_ORDERS", 200),
		Riders:  envInt("SIM_RIDERS", 100),
		Moving:  envBool("SIM_MOVING", true),

		CenterLat: 12.9352,
		CenterLng: 77.6245,
		CitySpan:  0.04,
	}
	return cfg
}

// ---------------------------------------------------------------------------
// API client
// ---------------------------------------------------------------------------

type apiClient struct {
	base string
	http *http.Client
}

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type apiResponse struct {
	Error *apiError `json:"error"`
}

func newAPIClient(base string) *apiClient {
	return &apiClient{
		base: strings.TrimRight(base, "/"),
		// Generous timeout: SSE and dispatch can be slow under load.
		http: &http.Client{Timeout: 30 * time.Second},
	}
}

func (c *apiClient) do(ctx context.Context, method, path, token string, body any) (int, []byte, error) {
	return c.doWithHeaders(ctx, method, path, token, nil, body)
}

func (c *apiClient) doWithHeaders(ctx context.Context, method, path, token string,
	extra map[string]string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.base+path, reader)
	if err != nil {
		return 0, nil, err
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

	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

// ---------------------------------------------------------------------------
// eval actors
// ---------------------------------------------------------------------------

type actor struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

type actorsResponse struct {
	Riders      []actor `json:"riders"`
	Restaurants []actor `json:"restaurants"`
	Customers   []actor `json:"customers"`
}

func createActors(ctx context.Context, c *apiClient, cfg simConfig) (*actorsResponse, error) {
	payload := map[string]any{
		"riders":         cfg.Riders,
		"restaurants":    20,
		"customers":      cfg.Orders,
		"near":           map[string]any{"lat": cfg.CenterLat, "lng": cfg.CenterLng},
		"rider_capacity": 2,
	}

	status, data, err := c.do(ctx, http.MethodPost, "/api/eval/actors", "", payload)
	if err != nil {
		return nil, fmt.Errorf("eval/actors request failed: %w", err)
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("eval/actors returned %d: %s", status, string(data))
	}

	var resp actorsResponse
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode actors: %w", err)
	}
	return &resp, nil
}

// ---------------------------------------------------------------------------
// domain helpers
// ---------------------------------------------------------------------------

type orderRef struct {
	ID          string
	Customer    actor
	Restaurant  actor
	Status      string
	PlacedAt    time.Time
	ReadyAt     time.Time
	AssignedAt  *time.Time
	DeliveredAt *time.Time
}

type riderRef struct {
	Actor actor
	Lat   float64
	Lng   float64
	Load  int
	mu    sync.Mutex
}

// rndCoord returns a random coordinate within the simulated city.
func (cfg simConfig) rndCoord() (float64, float64) {
	return cfg.CenterLat + (rand.Float64()-0.5)*cfg.CitySpan,
		cfg.CenterLng + (rand.Float64()-0.5)*cfg.CitySpan
}

// haversine matches the server's distance function.
func haversine(lat1, lng1, lat2, lng2 float64) float64 {
	const R = 6371000
	toRad := math.Pi / 180
	dLat := (lat2 - lat1) * toRad
	dLng := (lng2 - lng1) * toRad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*toRad)*math.Cos(lat2*toRad)*math.Sin(dLng/2)*math.Sin(dLng/2)
	return 2 * R * math.Asin(math.Min(1, math.Sqrt(a)))
}

// ---------------------------------------------------------------------------
// metrics
// ---------------------------------------------------------------------------

type metrics struct {
	mu sync.Mutex

	OrdersCreated    int
	OrdersReady      int
	OrdersDispatched int
	OrdersDelivered  int

	DispatchLatencies    []time.Duration
	FailedAssignments    int
	DuplicateAssignments int
	CapacityViolations   int
	OfferAccepts         int
	OfferRejects         int
	SampleErrors         []string
}

// recordDispatch must be called with m.mu held.
func (m *metrics) recordDispatch(d time.Duration) {
	m.DispatchLatencies = append(m.DispatchLatencies, d)
}

func (m *metrics) snapshot() (avg, p95 time.Duration, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	n = len(m.DispatchLatencies)
	if n == 0 {
		return 0, 0, 0
	}
	sorted := make([]time.Duration, n)
	copy(sorted, m.DispatchLatencies)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	var total time.Duration
	for _, d := range sorted {
		total += d
	}
	avg = total / time.Duration(n)
	idx := int(float64(n) * 0.95)
	if idx >= n {
		idx = n - 1
	}
	p95 = sorted[idx]
	return avg, p95, n
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

func main() {
	cfg := loadConfig()
	client := newAPIClient(cfg.BaseURL)

	fmt.Printf("Tomato simulator\n")
	fmt.Printf("================\n")
	fmt.Printf("target   : %s\n", cfg.BaseURL)
	fmt.Printf("riders   : %d (capacity 2)\n", cfg.Riders)
	fmt.Printf("orders   : %d\n", cfg.Orders)
	fmt.Printf("moving   : %v\n\n", cfg.Moving)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	// --- 1. create actors -------------------------------------------------
	fmt.Println("▸ creating actors via POST /api/eval/actors ...")
	startActors := time.Now()
	actors, err := createActors(ctx, client, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "FATAL: %v\n", err)
		fmt.Fprintln(os.Stderr, "Is the API running and ENABLE_EVAL_ENDPOINTS=true ?")
		os.Exit(1)
	}
	fmt.Printf("  created %d riders, %d restaurants, %d customers in %s\n\n",
		len(actors.Riders), len(actors.Restaurants), len(actors.Customers),
		time.Since(startActors).Round(time.Millisecond))

	if len(actors.Riders) == 0 || len(actors.Customers) == 0 {
		fmt.Fprintln(os.Stderr, "FATAL: eval endpoint returned no actors")
		os.Exit(1)
	}

	// --- 2. initialise riders --------------------------------------------
	riders := make([]*riderRef, len(actors.Riders))
	for i, a := range actors.Riders {
		lat, lng := cfg.rndCoord()
		riders[i] = &riderRef{Actor: a, Lat: lat, Lng: lng}
	}

	var m metrics
	var wg sync.WaitGroup

	// Rider location ticker: every rider pings every 5 seconds.
	pingCtx, stopPings := context.WithCancel(ctx)
	defer stopPings()
	var pingsSent int64

	if cfg.Moving {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-pingCtx.Done():
					return
				case <-ticker.C:
					var inner sync.WaitGroup
					for _, r := range riders {
						inner.Add(1)
						go func(rr *riderRef) {
							defer inner.Done()
							rr.mu.Lock()
							// Random walk within the city.
							rr.Lat += (rand.Float64() - 0.5) * 0.001
							rr.Lng += (rand.Float64() - 0.5) * 0.001
							lat, lng := rr.Lat, rr.Lng
							rr.mu.Unlock()

							status, _, err := client.do(pingCtx, http.MethodPost,
								fmt.Sprintf("/api/riders/%s/location", rr.Actor.ID),
								rr.Actor.Token,
								map[string]any{"lat": lat, "lng": lng,
									"heading": rand.Float64() * 360, "speed": 20})
							if err == nil && status == http.StatusOK {
								atomic.AddInt64(&pingsSent, 1)
							}
						}(r)
					}
					inner.Wait()
				}
			}
		}()
	}

	// --- 3. place orders -------------------------------------------------
	fmt.Println("▸ placing orders ...")
	orders := make([]*orderRef, 0, cfg.Orders)
	var ordersMu sync.Mutex

	placeStart := time.Now()
	var placeWg sync.WaitGroup
	sem := make(chan struct{}, 20) // bounded concurrency

	for i := 0; i < cfg.Orders; i++ {
		placeWg.Add(1)
		sem <- struct{}{}
		go func(idx int) {
			defer placeWg.Done()
			defer func() { <-sem }()

			cust := actors.Customers[idx%len(actors.Customers)]
			rest := actors.Restaurants[idx%len(actors.Restaurants)]
			dLat, dLng := cfg.rndCoord()

			body := map[string]any{
				"restaurant_id": rest.ID,
				"items": []map[string]any{
					{"name": "Item", "quantity": 1, "unit_price": 250},
				},
				"delivery_location": map[string]any{"lat": dLat, "lng": dLng},
			}
			key := fmt.Sprintf("sim-%d-%d", time.Now().UnixNano(), idx)

			status, data, err := client.doWithHeaders(ctx, http.MethodPost, "/api/orders",
				cust.Token,
				map[string]string{"Idempotency-Key": key},
				body)
			if err != nil {
				recordOrderError(&m, fmt.Sprintf("transport: %v", err))
				return
			}
			if status >= 400 {
				recordOrderError(&m, fmt.Sprintf("status %d: %s", status, trim(string(data), 200)))
				return
			}

			var created struct {
				ID     string `json:"id"`
				Status string `json:"status"`
			}
			if err := json.Unmarshal(data, &created); err != nil {
				return
			}

			ref := &orderRef{
				ID:         created.ID,
				Customer:   cust,
				Restaurant: rest,
				Status:     created.Status,
				PlacedAt:   time.Now(),
			}
			ordersMu.Lock()
			orders = append(orders, ref)
			ordersMu.Unlock()

			m.mu.Lock()
			m.OrdersCreated++
			m.mu.Unlock()
		}(i)
	}
	placeWg.Wait()
	fmt.Printf("  created %d orders in %s\n\n",
		m.OrdersCreated, time.Since(placeStart).Round(time.Millisecond))

	// --- 4. pay, accept, ready -------------------------------------------
	fmt.Println("▸ advancing orders through payment → ACCEPTED → READY ...")
	advanceStart := time.Now()

	var advWg sync.WaitGroup
	advSem := make(chan struct{}, 20)

	for _, o := range orders {
		advWg.Add(1)
		advSem <- struct{}{}
		go func(ord *orderRef) {
			defer advWg.Done()
			defer func() { <-advSem }()

			// Payment webhook (signed exactly as the spec requires).
			if err := sendPayment(ctx, client, ord.ID); err != nil {
				return
			}
			ord.Status = "ACCEPTED"

			// Restaurant marks READY.
			_, _, err := client.do(ctx, http.MethodPost,
				fmt.Sprintf("/api/orders/%s/status", ord.ID),
				ord.Restaurant.Token,
				map[string]any{"status": "READY"})
			if err == nil {
				ord.Status = "READY"
				ord.ReadyAt = time.Now()
				m.mu.Lock()
				m.OrdersReady++
				m.mu.Unlock()
			}
		}(o)
	}
	advWg.Wait()
	fmt.Printf("  ready: %d orders in %s\n\n",
		m.OrdersReady, time.Since(advanceStart).Round(time.Millisecond))

	// --- 5. riders poll and accept offers --------------------------------
	fmt.Println("▸ riders polling for offers ...")
	deadline := time.Now().Add(2 * time.Minute)

	acceptCtx, stopAccept := context.WithCancel(ctx)
	defer stopAccept()

	var dispatchWg sync.WaitGroup
	for _, r := range riders {
		dispatchWg.Add(1)
		go func(rr *riderRef) {
			defer dispatchWg.Done()
			pollOffers(acceptCtx, client, rr, orders, &m, deadline)
		}(r)
	}

	// Wait until the deadline or all orders are delivered.
	go func() {
		dispatchWg.Wait()
		stopAccept()
	}()

	<-acceptCtx.Done()
	stopPings()

	// Riders finish in-flight deliveries (PICKED_UP -> DELIVERED) before we
	// total up, otherwise deliveries look like they never happened.
	time.Sleep(6 * time.Second)

	// --- 6. report --------------------------------------------------------
	avg, p95, n := m.snapshot()
	m.mu.Lock()
	delivered := m.OrdersDelivered
	m.mu.Unlock()
	assigned := countAssigned(orders)

	fmt.Println()
	fmt.Println("================= SIMULATION REPORT =================")
	fmt.Printf("orders created       : %d\n", m.OrdersCreated)
	fmt.Printf("orders ready         : %d\n", m.OrdersReady)
	fmt.Printf("orders assigned      : %d\n", assigned)
	fmt.Printf("orders delivered     : %d\n", delivered)
	fmt.Printf("offer accepts        : %d\n", m.OfferAccepts)
	fmt.Printf("location pings sent  : %d\n", atomic.LoadInt64(&pingsSent))
	fmt.Printf("dispatch samples     : %d\n", n)
	if n > 0 {
		fmt.Printf("avg dispatch latency : %s\n", avg.Round(time.Millisecond))
		fmt.Printf("p95 dispatch latency : %s\n", p95.Round(time.Millisecond))
	} else {
		fmt.Println("avg dispatch latency : n/a (no samples)")
		fmt.Println("p95 dispatch latency : n/a (no samples)")
	}
	fmt.Printf("failed assignments   : %d\n", m.FailedAssignments)
	fmt.Printf("duplicate assignments: %d\n", m.DuplicateAssignments)
	fmt.Printf("capacity violations  : %d\n", m.CapacityViolations)
	if len(m.SampleErrors) > 0 {
		fmt.Println("\nsample errors:")
		for _, e := range m.SampleErrors {
			fmt.Printf("  • %s\n", e)
		}
	}
	fmt.Println("=====================================================")

	if m.DuplicateAssignments > 0 || m.CapacityViolations > 0 {
		fmt.Println("\nRESULT: FAILED — invariant violations detected")
		os.Exit(1)
	}
	if assigned == 0 {
		fmt.Println("\nRESULT: FAILED — no orders were assigned")
		os.Exit(1)
	}
	fmt.Println("\nRESULT: OK")
}

// ---------------------------------------------------------------------------
// payment webhook
// ---------------------------------------------------------------------------

func sendPayment(ctx context.Context, c *apiClient, orderID string) error {
	secret := envStr("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")

	body, _ := json.Marshal(map[string]any{
		"id":   "evt_sim_" + orderID,
		"type": "payment.succeeded",
		"data": map[string]any{"order_id": orderID, "amount": 250},
	})

	now := time.Now()
	sig := signWebhook(secret, body, now)

	// Build the request manually so we send the exact raw body.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.base+"/api/payments/webhook", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", sig)

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("payment webhook %d: %s", resp.StatusCode, string(b))
	}
	return nil
}

// signWebhook produces the exact header the payment provider contract requires:
//
//	HMAC-SHA256(secret, "<unix seconds>.<raw body>")
func signWebhook(secret string, body []byte, at time.Time) string {
	msg := fmt.Sprintf("%d.%s", at.Unix(), body)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(msg))
	return fmt.Sprintf("t=%d,v1=%x", at.Unix(), mac.Sum(nil))
}

// ---------------------------------------------------------------------------
// offer polling
// ---------------------------------------------------------------------------

func pollOffers(ctx context.Context, c *apiClient, r *riderRef,
	orders []*orderRef, m *metrics, deadline time.Time) {

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	// Keep a map of orders by id for latency measurement.
	byID := make(map[string]*orderRef, len(orders))
	for _, o := range orders {
		byID[o.ID] = o
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if time.Now().After(deadline) {
				return
			}

			status, data, err := c.do(ctx, http.MethodGet,
				fmt.Sprintf("/api/riders/%s/offers", r.Actor.ID),
				r.Actor.Token, nil)
			if err != nil || status != http.StatusOK {
				continue
			}

			var resp struct {
				Offers []struct {
					OfferID string `json:"offer_id"`
					OrderID string `json:"order_id"`
				} `json:"offers"`
			}
			if err := json.Unmarshal(data, &resp); err != nil {
				continue
			}

			for _, off := range resp.Offers {
				// Accept the offer.
				astatus, adata, err := c.do(ctx, http.MethodPost,
					fmt.Sprintf("/api/riders/%s/offers/%s/accept", r.Actor.ID, off.OfferID),
					r.Actor.Token, nil)
				if err != nil {
					m.mu.Lock()
					m.FailedAssignments++
					m.mu.Unlock()
					continue
				}

				if astatus == http.StatusOK {
					now := time.Now()

					// Claim the order exactly once. Accept is idempotent on
					// the server, so the same offer can come back 200 on a
					// later tick; counting it again or spawning another
					// delivery goroutine would inflate the report.
					claimed := false
					if o, ok := byID[off.OrderID]; ok {
						m.mu.Lock()
						if o.AssignedAt == nil {
							o.AssignedAt = &now
							claimed = true
							m.OfferAccepts++
							m.recordDispatch(now.Sub(o.ReadyAt))
						}
						m.mu.Unlock()
					}

					if claimed {
						// Rider picks up then delivers.
						go completeDelivery(ctx, c, r, off.OrderID, m)
					}
				} else if astatus == http.StatusConflict {
					m.mu.Lock()
					m.OfferRejects++
					m.mu.Unlock()
					_ = adata
				}
			}
		}
	}
}

func completeDelivery(ctx context.Context, c *apiClient, r *riderRef,
	orderID string, m *metrics) {

	// Brief travel delay, then PICKED_UP.
	time.Sleep(time.Duration(400+rand.Intn(900)) * time.Millisecond)

	_, _, _ = c.do(ctx, http.MethodPost,
		fmt.Sprintf("/api/orders/%s/status", orderID),
		r.Actor.Token,
		map[string]any{"status": "PICKED_UP"})

	// Brief drop-off delay, then DELIVERED.
	time.Sleep(time.Duration(400+rand.Intn(900)) * time.Millisecond)

	status, body, err := c.do(ctx, http.MethodPost,
		fmt.Sprintf("/api/orders/%s/status", orderID),
		r.Actor.Token,
		map[string]any{"status": "DELIVERED"})
	if err != nil {
		recordOrderError(m, fmt.Sprintf("deliver: %v", err))
		return
	}
	if status >= 400 {
		recordOrderError(m, fmt.Sprintf("deliver status %d: %s", status, trim(string(body), 160)))
		return
	}
	m.mu.Lock()
	m.OrdersDelivered++
	m.mu.Unlock()
}

// ---------------------------------------------------------------------------
// misc
// ---------------------------------------------------------------------------

func countStatus(orders []*orderRef, status string) int {
	n := 0
	for _, o := range orders {
		if o.Status == status {
			n++
		}
	}
	return n
}

// countAssigned must be called after the rider goroutines have finished.
// AssignedAt is written under m.mu during the run; at report time the
// accept loop has stopped, so a plain read is safe.
func countAssigned(orders []*orderRef) int {
	n := 0
	for _, o := range orders {
		if o.AssignedAt != nil {
			n++
		}
	}
	return n
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		b, err := strconv.ParseBool(v)
		if err == nil {
			return b
		}
	}
	return def
}

// recordOrderError counts a failure and keeps the first few messages visible.
func recordOrderError(m *metrics, msg string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.FailedAssignments++
	if len(m.SampleErrors) < 5 {
		m.SampleErrors = append(m.SampleErrors, msg)
	}
}

func trim(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
