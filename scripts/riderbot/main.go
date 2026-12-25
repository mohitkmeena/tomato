// Command riderbot is an autonomous rider that drives the full delivery
// lifecycle through the public HTTP API:
//
//  1. pings GPS every few seconds (so the customer's SSE stream shows live
//     rider movement and the ETA updates)
//  2. polls for delivery offers and accepts them
//  3. drives from its current position to the restaurant pickup point
//  4. marks PICKED_UP
//  5. drives from the restaurant to the customer's delivery point
//  6. marks DELIVERED, then starts again for the next offer
//
// It is intended to run alongside the simulator (or any order flow) so you can
// watch a live SSE stream and see the rider actually move toward the customer.
//
// Usage:
//
//	go run ./scripts/riderbot
//
// Environment:
//
//	BASE_URL            default http://localhost:8080
//	BOT_RIDERS          number of riders to run (default 1)
//	BOT_PING_INTERVAL   GPS ping cadence (default 5s — matches the brief)
//	BOT_SPEED_KMH       how fast the bot drives (default 25)
//	BOT_DRY_RUN         if "true", do not accept/mark; only ping and list
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// ---------------------------------------------------------------------------
// config
// ---------------------------------------------------------------------------

type config struct {
	BaseURL      string
	Riders       int
	PingInterval time.Duration
	SpeedKMH     float64
	DryRun       bool
	// Login mode: use an existing rider account instead of creating actors.
	// This is what you want if the seeded rider (rider@tomato.test) is the
	// one dispatch sends offers to.
	RiderEmail string
	RiderPass  string
}

func loadConfig() config {
	return config{
		BaseURL:      envStr("BASE_URL", "http://localhost:8080"),
		Riders:       envInt("BOT_RIDERS", 1),
		PingInterval: envDur("BOT_PING_INTERVAL", 5*time.Second),
		SpeedKMH:     envFloat("BOT_SPEED_KMH", 25),
		DryRun:       envBool("BOT_DRY_RUN", false),
		RiderEmail:   envStr("BOT_RIDER_EMAIL", ""),
		RiderPass:    envStr("BOT_RIDER_PASSWORD", ""),
	}
}

// ---------------------------------------------------------------------------
// HTTP client
// ---------------------------------------------------------------------------

type client struct {
	base string
	http *http.Client
}

func newClient(base string) *client {
	return &client{base: strings.TrimRight(base, "/"), http: &http.Client{Timeout: 15 * time.Second}}
}

func (c *client) do(ctx context.Context, method, path, token string, body any) (int, []byte, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, r)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data, nil
}

// ---------------------------------------------------------------------------
// types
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

type offer struct {
	OfferID     string  `json:"offer_id"`
	OrderID     string  `json:"order_id"`
	Restaurant  string  `json:"restaurant_name"`
	PickupLat   float64 `json:"pickup_lat"`
	PickupLng   float64 `json:"pickup_lng"`
	DeliveryLat float64 `json:"delivery_lat"`
	DeliveryLng float64 `json:"delivery_lng"`
}

type point struct{ lat, lng float64 }

// ---------------------------------------------------------------------------
// rider bot
// ---------------------------------------------------------------------------

type riderBot struct {
	cfg    config
	client *client
	actor  actor
	// pos is the bot's simulated GPS position.
	pos point
	// leg is the point it is currently driving toward (pickup, then dropoff).
	leg point
	// dropoff is the customer's delivery point for the current order.
	dropoff point
	// state is IDLE / TO_PICKUP / TO_DROPOFF.
	state string
	order string // current order id being delivered
}

func newRiderBot(cfg config, c *client, a actor) *riderBot {
	// Start near the restaurant cluster; any position works.
	return &riderBot{
		cfg: cfg, client: c, actor: a,
		pos:   point{lat: 12.9352, lng: 77.6245},
		state: "IDLE",
	}
}

func (b *riderBot) run(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	ping := time.NewTicker(b.cfg.PingInterval)
	defer ping.Stop()

	// Poll offers a bit faster than the ping so acceptance is prompt.
	poll := time.NewTicker(2 * time.Second)
	defer poll.Stop()

	// Drive a little every second so movement looks smooth on SSE.
	drive := time.NewTicker(1 * time.Second)
	defer drive.Stop()

	// send the first ping immediately so the rider is online
	b.ping(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ping.C:
			b.ping(ctx)
		case <-poll.C:
			b.pollAndAccept(ctx)
		case <-drive.C:
			b.advance(ctx)
		}
	}
}

// ping sends the current position to the location endpoint.
func (b *riderBot) ping(ctx context.Context) {
	st, data, err := b.client.do(ctx, http.MethodPost,
		fmt.Sprintf("/api/riders/%s/location", b.actor.ID),
		b.actor.Token,
		map[string]any{
			"lat": b.pos.lat, "lng": b.pos.lng,
			"heading": b.heading(), "speed": b.cfg.SpeedKMH,
		})
	if err != nil || st >= 400 {
		log.Printf("[%s] ping failed (%d): %v %s", short(b.actor.ID), st, err, trim(string(data), 120))
	}
}

func (b *riderBot) heading() float64 {
	dlat := b.leg.lat - b.pos.lat
	dlng := b.leg.lng - b.pos.lng
	deg := math.Atan2(dlng, dlat) * 180 / math.Pi
	if deg < 0 {
		deg += 360
	}
	return deg
}

// pollAndAccept looks for an offer and accepts it when idle.
func (b *riderBot) pollAndAccept(ctx context.Context) {
	if b.state != "IDLE" || b.cfg.DryRun {
		return
	}

	st, data, err := b.client.do(ctx, http.MethodGet,
		fmt.Sprintf("/api/riders/%s/offers", b.actor.ID), b.actor.Token, nil)
	if err != nil || st != http.StatusOK {
		return
	}

	var resp struct {
		Offers []offer `json:"offers"`
	}
	if err := json.Unmarshal(data, &resp); err != nil || len(resp.Offers) == 0 {
		return
	}

	o := resp.Offers[0]

	ast, adata, err := b.client.do(ctx, http.MethodPost,
		fmt.Sprintf("/api/riders/%s/offers/%s/accept", b.actor.ID, o.OfferID),
		b.actor.Token, map[string]any{})
	if err != nil || ast != http.StatusOK {
		log.Printf("[%s] accept failed (%d): %s", short(b.actor.ID), ast, trim(string(adata), 120))
		return
	}

	b.order = o.OrderID
	b.leg = point{lat: o.PickupLat, lng: o.PickupLng}
	b.dropoff = point{lat: o.DeliveryLat, lng: o.DeliveryLng}
	b.state = "TO_PICKUP"
	log.Printf("[%s] accepted offer %s for order %s — driving to pickup %.4f,%.4f",
		short(b.actor.ID), short(o.OfferID), short(o.OrderID), b.leg.lat, b.leg.lng)
}

// advance moves the bot toward the current leg target, then transitions state.
func (b *riderBot) advance(ctx context.Context) {
	if b.state == "IDLE" {
		return
	}

	dist := haversine(b.pos, b.leg)
	// distance covered in one 1-second tick
	stepM := b.cfg.SpeedKMH * 1000 / 3600

	if dist <= stepM+1 || dist < 5 {
		// Arrived at the leg target.
		b.pos = b.leg
		switch b.state {
		case "TO_PICKUP":
			// Ping once at the pickup, then mark PICKED_UP.
			b.ping(ctx)
			b.markStatus(ctx, "PICKED_UP")
			// Now drive to the customer's delivery point.
			b.leg = b.dropoff
			b.state = "TO_DROPOFF"
			log.Printf("[%s] picked up order %s — driving to customer %.4f,%.4f",
				short(b.actor.ID), short(b.order), b.leg.lat, b.leg.lng)
		case "TO_DROPOFF":
			b.ping(ctx)
			b.markStatus(ctx, "DELIVERED")
			log.Printf("[%s] delivered order %s", short(b.actor.ID), short(b.order))
			b.state = "IDLE"
			b.order = ""
		}
		return
	}

	// Move a step toward the leg target.
	frac := stepM / dist
	b.pos.lat += (b.leg.lat - b.pos.lat) * frac
	b.pos.lng += (b.leg.lng - b.pos.lng) * frac
}

func (b *riderBot) markStatus(ctx context.Context, status string) {
	st, data, err := b.client.do(ctx, http.MethodPost,
		fmt.Sprintf("/api/orders/%s/status", b.order),
		b.actor.Token, map[string]any{"status": status})
	if err != nil || st >= 400 {
		log.Printf("[%s] mark %s failed (%d): %v %s", short(b.actor.ID), status, st, err, trim(string(data), 120))
	}
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

func main() {
	cfg := loadConfig()
	c := newClient(cfg.BaseURL)

	fmt.Printf("Tomato rider bot\n")
	fmt.Printf("  target       : %s\n", cfg.BaseURL)
	fmt.Printf("  riders       : %d\n", cfg.Riders)
	fmt.Printf("  ping interval: %s\n", cfg.PingInterval)
	fmt.Printf("  speed        : %.0f km/h\n\n", cfg.SpeedKMH)

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// --- obtain riders ---------------------------------------------------
	var riders []actor

	if cfg.RiderEmail != "" {
		// Login mode: drive an EXISTING rider account (e.g. the seeded
		// rider@tomato.test). Use this when dispatch sends offers to a
		// rider you did not create via /api/eval/actors.
		st, data, err := c.do(ctx, http.MethodPost, "/api/auth/login", "", map[string]any{
			"email": cfg.RiderEmail, "password": cfg.RiderPass,
		})
		if err != nil || st >= 400 {
			fmt.Fprintf(os.Stderr, "FATAL: login %s failed (%d): %v %s\n",
				cfg.RiderEmail, st, err, trim(string(data), 200))
			os.Exit(1)
		}
		var lr struct {
			Token string `json:"token"`
			User  struct {
				ID string `json:"id"`
			} `json:"user"`
		}
		if err := json.Unmarshal(data, &lr); err != nil {
			fmt.Fprintf(os.Stderr, "FATAL: decode login: %v\n", err)
			os.Exit(1)
		}
		riders = []actor{{ID: lr.User.ID, Token: lr.Token}}
		fmt.Printf("  logged in as %s (rider %s)\n", cfg.RiderEmail, lr.User.ID)
	} else {
		st, data, err := c.do(ctx, http.MethodPost, "/api/eval/actors", "", map[string]any{
			"riders": cfg.Riders, "restaurants": 0, "customers": 0,
			"near":           map[string]any{"lat": 12.9352, "lng": 77.6245},
			"rider_capacity": 2,
		})
		if err != nil || st >= 400 {
			fmt.Fprintf(os.Stderr, "FATAL: /api/eval/actors failed (%d): %v %s\n", st, err, trim(string(data), 200))
			fmt.Fprintln(os.Stderr, "Is the API running and ENABLE_EVAL_ENDPOINTS=true?")
			os.Exit(1)
		}
		var ar actorsResponse
		if err := json.Unmarshal(data, &ar); err != nil {
			fmt.Fprintf(os.Stderr, "FATAL: decode actors: %v\n", err)
			os.Exit(1)
		}
		if len(ar.Riders) == 0 {
			fmt.Fprintln(os.Stderr, "FATAL: eval returned no riders (riders=0?)")
			os.Exit(1)
		}
		riders = ar.Riders
	}

	// Spread riders around the city a little so they aren't identical.
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	var wg sync.WaitGroup
	for i := 0; i < len(riders); i++ {
		a := riders[i]
		bot := newRiderBot(cfg, c, a)
		bot.pos.lat += (r.Float64() - 0.5) * 0.01
		bot.pos.lng += (r.Float64() - 0.5) * 0.01
		fmt.Printf("  rider %s (id %s)\n", short(a.ID), a.ID)

		wg.Add(1)
		go bot.run(ctx, &wg)
	}

	fmt.Println("\nrider bot running — Ctrl+C to stop")
	<-ctx.Done()
	fmt.Println("\nshutting down...")
	wg.Wait()
	fmt.Println("stopped")
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func haversine(a, b point) float64 {
	const R = 6371000.0
	toRad := math.Pi / 180
	dLat := (b.lat - a.lat) * toRad
	dLng := (b.lng - a.lng) * toRad
	x := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(a.lat*toRad)*math.Cos(b.lat*toRad)*math.Sin(dLng/2)*math.Sin(dLng/2)
	return 2 * R * math.Asin(math.Min(1, math.Sqrt(x)))
}

func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func trim(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func envStr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func envInt(k string, d int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return d
}

func envFloat(k string, d float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return d
}

func envBool(k string, d bool) bool {
	if v := os.Getenv(k); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return d
}

func envDur(k string, d time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if dd, err := time.ParseDuration(v); err == nil {
			return dd
		}
	}
	return d
}
