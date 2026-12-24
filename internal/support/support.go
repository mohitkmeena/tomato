package support

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/tomato/tomato/internal/common"
	"github.com/tomato/tomato/internal/orders"
	"github.com/tomato/tomato/internal/riders"
	"github.com/tomato/tomato/internal/tracking"
)

// ToolResult is the output of one grounded data retrieval.
type ToolResult struct {
	Tool   string         `json:"tool"`
	Data   map[string]any `json:"data"`
	Status string         `json:"status"` // ok | unavailable | not_found
}

// Answer is the response of POST /api/support/ask.
type Answer struct {
	OrderID  string       `json:"order_id"`
	Question string       `json:"question"`
	Answer   string       `json:"answer"`
	Intent   string       `json:"intent"`
	Tools    []ToolResult `json:"tools_used"`
	Delay    *DelayClass  `json:"delay_classification,omitempty"`
}

// DelayClass is the ops-facing delay category.
type DelayClass struct {
	Category string `json:"category"`
	Reason   string `json:"reason"`
}

// Delay categories.
const (
	DelayRestaurantPrep = "RESTAURANT_PREPARATION_DELAY"
	DelayRiderAssign    = "RIDER_ASSIGNMENT_DELAY"
	DelayRiderTravel    = "RIDER_TRAVEL_DELAY"
	DelayPayment        = "PAYMENT_DELAY"
	DelayLocationStale  = "LOCATION_STALE"
	DelayNone           = "NO_DELAY"
	DelayUnknown        = "UNKNOWN"
)

// Service answers support questions from real order data via tool calls.
//
// When an LLM is configured (ANTHROPIC_API_KEY), a real model decides which
// grounded tools to call and composes the reply from those results alone —
// so free-form questions are understood rather than pattern-matched.
//
// Without a key, a deterministic tool pipeline is used instead. Either way
// every factual statement comes from a ToolResult: if a tool returns
// unavailable/not_found, the answer says so explicitly. This service never
// fabricates a status, location or ETA.
type Service struct {
	orders *orders.Service
	riders *riders.Service
	eta    tracking.ETAConfig
	log    *slog.Logger
	llm    LLMClient // nil => deterministic pipeline
}

// NewService builds a support service with no LLM (deterministic pipeline).
func NewService(ordersSvc *orders.Service, ridersSvc *riders.Service, eta tracking.ETAConfig, log *slog.Logger) *Service {
	if log == nil {
		log = slog.Default()
	}
	return &Service{orders: ordersSvc, riders: ridersSvc, eta: eta, log: log}
}

// WithLLM attaches a model client. When set, Ask uses a real tool-use loop.
func (s *Service) WithLLM(c LLMClient) *Service {
	s.llm = c
	return s
}

// executeTool dispatches a named grounded tool. It is the ONLY path by which
// the model learns facts about the order.
func (s *Service) executeTool(ctx context.Context, order *orders.Order, name string, args map[string]any) (ToolResult, error) {
	switch name {
	case "GetOrderDetails":
		return s.toolGetOrderDetails(order), nil
	case "GetOrderStatus":
		return s.toolGetOrderStatus(order), nil
	case "GetAssignedRider":
		return s.toolGetAssignedRider(ctx, order), nil
	case "GetLatestRiderLocation":
		riderID, _ := args["rider_id"].(string)
		if riderID == "" && order.AssignedRiderID != nil {
			riderID = *order.AssignedRiderID
		}
		if riderID == "" {
			return ToolResult{Tool: name, Status: "not_found",
				Data: map[string]any{"message": "no rider is assigned to this order"}}, nil
		}
		return s.toolGetLatestRiderLocation(ctx, riderID), nil
	case "CalculateETA":
		return s.toolCalculateETA(ctx, order), nil
	case "GetOrderTimeline":
		return s.toolGetOrderTimeline(ctx, order.ID), nil
	default:
		return ToolResult{Tool: name, Status: "not_found",
			Data: map[string]any{"message": "unknown tool"}}, nil
	}
}

// Ask answers a customer question about an order.
//
// With an LLM configured this runs a real tool-use loop: the model reads the
// question, decides which grounded tools to call, and composes a reply from
// those results. That is what lets it handle free-form phrasing instead of
// pattern-matching keywords.
func (s *Service) Ask(ctx context.Context, actor orders.Actor, orderID, question string) (*Answer, error) {
	// Ownership: a customer may only ask about their own orders.
	order, err := s.orders.GetForActor(ctx, orderID, actor)
	if err != nil {
		return nil, err
	}

	// --- model path -------------------------------------------------------
	if s.llm != nil {
		out, lerr := s.llm.Answer(ctx, LLMRequest{
			Question: question,
			OrderID:  orderID,
			Status:   string(order.Status),
			Execute: func(ctx context.Context, tool string, args map[string]any) (ToolResult, error) {
				return s.executeTool(ctx, order, tool, args)
			},
		})
		if lerr != nil {
			// Do not silently drop the model failure into a fabricated answer;
			// fall through to the deterministic pipeline and log it.
			s.log.Error("support: llm failed, using deterministic pipeline",
				"order_id", orderID, "error", lerr)
		} else {
			intent := out.Intent
			if intent == "" {
				intent = "unknown"
			}
			// Delay classification only when the caller actually asked about
			// the order; a greeting gets none.
			var delay *DelayClass
			switch intent {
			case "why_is_it_late", "where_is_my_order":
				delay = s.classifyDelay(ctx, order, out.Tools)
			}
			return &Answer{
				OrderID:  orderID,
				Question: question,
				Answer:   out.Text,
				Intent:   intent,
				Tools:    out.Tools,
				Delay:    delay,
			}, nil
		}
	}

	// --- deterministic fallback -----------------------------------------
	intent := classifyIntent(question)
	var tools []ToolResult
	var answer string

	// Every path runs tools and builds the answer from tool output only.
	// A greeting or an unrelated question is NOT turned into a fabricated
	// order status — it gets a plain response naming what we can answer.
	switch intent {
	case IntentWhere:
		tools, answer = s.whereIsMyOrder(ctx, order)

	case IntentWhyLate:
		tools, answer = s.whyIsItLate(ctx, order)

	case IntentPickedUp:
		tools, answer = s.hasRiderPickedUp(ctx, order)

	case IntentETA:
		tools, answer = s.estimatedDelivery(ctx, order)

	case IntentGreeting:
		// No tools: there is no order question to answer. Say so and show
		// what we can help with, instead of inventing a status.
		answer = "Hello! I can tell you about order " + shortID(order.ID) +
			". Try asking: \"Where is my order?\", \"Why is it late?\", " +
			"\"Has my rider picked it up?\", or \"What is the estimated delivery time?\""

	case IntentUnsupported:
		// Still grounded: we only say what we actually know about the order,
		// and we say that the question itself was not understood.
		detail := s.toolGetOrderDetails(order)
		tools = []ToolResult{detail}
		answer = fmt.Sprintf(
			"I could not understand that as a question about order %s (current status: %s). "+
				"I can help with: \"Where is my order?\", \"Why is it late?\", "+
				"\"Has my rider picked it up?\", or \"What is the estimated delivery time?\"",
			shortID(order.ID), order.Status)

	default:
		// Defensive: never fall back to a fabricated order status.
		answer = "I could not understand that question. I can help with " +
			"order status, delays, pickup, and delivery estimates."
	}

	var delay *DelayClass
	// Delay classification is only meaningful when the caller actually asked
	// about the order. A greeting or an off-topic question gets none.
	switch intent {
	case IntentWhyLate, IntentWhere:
		delay = s.classifyDelay(ctx, order, tools)
	}

	return &Answer{
		OrderID:  orderID,
		Question: question,
		Answer:   answer,
		Intent:   intent,
		Tools:    tools,
		Delay:    delay,
	}, nil
}

// --- tools -----------------------------------------------------------------

// toolGetOrderDetails returns order details.
func (s *Service) toolGetOrderDetails(order *orders.Order) ToolResult {
	return ToolResult{
		Tool:   "GetOrderDetails",
		Status: "ok",
		Data: map[string]any{
			"order_id":      order.ID,
			"status":        order.Status,
			"total":         order.Total,
			"restaurant_id": order.RestaurantID,
			"created_at":    order.CreatedAt,
		},
	}
}

// toolGetOrderStatus returns just the status.
func (s *Service) toolGetOrderStatus(order *orders.Order) ToolResult {
	return ToolResult{
		Tool:   "GetOrderStatus",
		Status: "ok",
		Data:   map[string]any{"status": order.Status},
	}
}

// toolGetAssignedRider returns the assigned rider, if any.
func (s *Service) toolGetAssignedRider(ctx context.Context, order *orders.Order) ToolResult {
	if order.AssignedRiderID == nil {
		return ToolResult{
			Tool:   "GetAssignedRider",
			Status: "not_found",
			Data:   map[string]any{"message": "no rider has been assigned to this order yet"},
		}
	}
	return ToolResult{
		Tool:   "GetAssignedRider",
		Status: "ok",
		Data:   map[string]any{"rider_id": *order.AssignedRiderID},
	}
}

// toolGetLatestRiderLocation returns the rider's last GPS position.
func (s *Service) toolGetLatestRiderLocation(ctx context.Context, riderID string) ToolResult {
	ping, at, err := s.riders.GetLocation(ctx, riderID)
	if err != nil {
		return ToolResult{
			Tool:   "GetLatestRiderLocation",
			Status: "unavailable",
			Data:   map[string]any{"message": "rider location is not available right now"},
		}
	}
	return ToolResult{
		Tool:   "GetLatestRiderLocation",
		Status: "ok",
		Data: map[string]any{
			"lat":         ping.Lat,
			"lng":         ping.Lng,
			"timestamp":   at,
			"age_seconds": time.Since(at).Seconds(),
		},
	}
}

// toolCalculateETA returns the estimated delivery time.
func (s *Service) toolCalculateETA(ctx context.Context, order *orders.Order) ToolResult {
	if order.AssignedRiderID == nil {
		return ToolResult{
			Tool:   "CalculateETA",
			Status: "unavailable",
			Data:   map[string]any{"message": "no rider assigned yet, so no ETA is available"},
		}
	}

	ping, at, err := s.riders.GetLocation(ctx, *order.AssignedRiderID)
	if err != nil {
		return ToolResult{
			Tool:   "CalculateETA",
			Status: "unavailable",
			Data:   map[string]any{"message": "rider location is not available, so no ETA is available"},
		}
	}

	riderPos := common.LatLng{Lat: ping.Lat, Lng: ping.Lng}
	dropoff := order.DeliveryPoint()
	beforePickup := order.Status != orders.StatusPickedUp && order.Status != orders.StatusDelivered
	eta := tracking.ComputeETA(s.eta, riderPos, dropoff, beforePickup)
	mins := tracking.ETASeconds(eta)

	return ToolResult{
		Tool:   "CalculateETA",
		Status: "ok",
		Data: map[string]any{
			"eta_minutes":          mins,
			"basis":                "straight_line_estimate",
			"location_age_seconds": time.Since(at).Seconds(),
		},
	}
}

// toolGetOrderTimeline returns the order event timeline.
func (s *Service) toolGetOrderTimeline(ctx context.Context, orderID string) ToolResult {
	events, err := s.orders.GetTimeline(ctx, orderID)
	if err != nil {
		return ToolResult{
			Tool:   "GetOrderTimeline",
			Status: "unavailable",
			Data:   map[string]any{"message": "order timeline is not available"},
		}
	}
	timeline := make([]map[string]any, 0, len(events))
	for _, e := range events {
		timeline = append(timeline, map[string]any{
			"event_type": e.EventType,
			"created_at": e.CreatedAt,
		})
	}
	return ToolResult{
		Tool:   "GetOrderTimeline",
		Status: "ok",
		Data:   map[string]any{"timeline": timeline},
	}
}

// --- intents ---------------------------------------------------------------

// Intent values returned by classifyIntent.
const (
	IntentWhere       = "where_is_my_order"
	IntentWhyLate     = "why_is_it_late"
	IntentPickedUp    = "has_rider_picked_up"
	IntentETA         = "estimated_delivery"
	IntentGreeting    = "greeting"
	IntentUnsupported = "unsupported_question"
)

// greetingWords are social niceties, not questions about an order.
var greetingWords = map[string]bool{
	"hi": true, "hey": true, "hello": true, "yo": true,
	"thanks": true, "thank": true, "thx": true, "ok": true, "okay": true,
	"bye": true, "good": true, "morning": true, "evening": true,
}

// classifyIntent maps a free-text question to a supported intent.
//
// The fallback is Unsupported, never a fabricated order status: a greeting or
// an unrelated question must not be answered as "your order is ...". The only
// way to reach an order answer is to actually ask about an order.
func classifyIntent(q string) string {
	q = strings.ToLower(strings.TrimSpace(q))
	if q == "" {
		return IntentUnsupported
	}

	// A greeting is not a question about an order.
	if greetingWords[q] {
		return IntentGreeting
	}

	switch {
	case strings.Contains(q, "why") && (strings.Contains(q, "late") || strings.Contains(q, "delay") || strings.Contains(q, "taking")):
		return IntentWhyLate
	case strings.Contains(q, "pick") && strings.Contains(q, "up"):
		return IntentPickedUp
	case strings.Contains(q, "eta") || strings.Contains(q, "estimate") ||
		strings.Contains(q, "arrive") || strings.Contains(q, "how long"):
		return IntentETA
	case strings.Contains(q, "where") || strings.Contains(q, "status") ||
		strings.Contains(q, "my order") || strings.Contains(q, "order"):
		return IntentWhere
	default:
		return IntentUnsupported
	}
}

// --- answers ---------------------------------------------------------------

func (s *Service) whereIsMyOrder(ctx context.Context, order *orders.Order) ([]ToolResult, string) {
	tools := []ToolResult{s.toolGetOrderDetails(order)}
	status := string(order.Status)

	// Build the answer strictly from tool data.
	var answer string
	switch order.Status {
	case orders.StatusPlaced:
		answer = fmt.Sprintf(
			"Your order %s has been placed and is waiting for payment confirmation. "+
				"The restaurant will begin preparing it once payment succeeds.",
			shortID(order.ID))
	case orders.StatusAccepted:
		answer = fmt.Sprintf(
			"Your order %s has been accepted and the restaurant is preparing your food. "+
				"Status: ACCEPTED.", shortID(order.ID))
	case orders.StatusReady:
		answer = fmt.Sprintf(
			"Your order %s is READY for pickup. We are finding a nearby rider. "+
				"Status: READY.", shortID(order.ID))
	case orders.StatusPickedUp:
		answer = fmt.Sprintf(
			"Your order %s has been picked up by the rider and is on its way to you. "+
				"Status: PICKED_UP.", shortID(order.ID))
	case orders.StatusDelivered:
		answer = fmt.Sprintf(
			"Your order %s has been delivered. Status: DELIVERED.", shortID(order.ID))
	case orders.StatusCancelled:
		answer = fmt.Sprintf(
			"Your order %s has been cancelled. Status: CANCELLED.", shortID(order.ID))
	default:
		answer = fmt.Sprintf("Your order %s is in status %s.", shortID(order.ID), status)
	}

	// Add rider/ETA data when available — every claim backed by a tool.
	if order.AssignedRiderID != nil {
		tools = append(tools, s.toolGetAssignedRider(ctx, order))
		locTool := s.toolGetLatestRiderLocation(ctx, *order.AssignedRiderID)
		tools = append(tools, locTool)

		if locTool.Status == "ok" {
			age, _ := locTool.Data["age_seconds"].(float64)
			if age > 60 {
				answer += fmt.Sprintf(
					" The rider's location was last updated %.0f seconds ago and may be stale.",
					age)
			} else {
				answer += " The rider is currently on the move."
			}
		} else {
			answer += " The rider's current location is not available right now."
		}

		etaTool := s.toolCalculateETA(ctx, order)
		tools = append(tools, etaTool)
		if etaTool.Status == "ok" {
			eta, _ := etaTool.Data["eta_minutes"].(int)
			answer += fmt.Sprintf(" Estimated delivery time is about %d minutes.", eta)
		}
	} else {
		tools = append(tools, s.toolGetAssignedRider(ctx, order))
		if order.Status == orders.StatusReady || order.Status == orders.StatusAccepted {
			answer += " No rider has been assigned yet. We are working on it."
		}
	}

	return tools, answer
}

func (s *Service) whyIsItLate(ctx context.Context, order *orders.Order) ([]ToolResult, string) {
	tools := []ToolResult{s.toolGetOrderDetails(order)}
	timeline := s.toolGetOrderTimeline(ctx, order.ID)
	tools = append(tools, timeline)

	// Find the delay from the timeline data, not from guesswork.
	delay := s.classifyDelay(ctx, order, tools)
	tools = append(tools, s.toolGetAssignedRider(ctx, order))

	if order.AssignedRiderID != nil {
		tools = append(tools, s.toolGetLatestRiderLocation(ctx, *order.AssignedRiderID))
	}

	var answer string
	switch delay.Category {
	case DelayPayment:
		answer = fmt.Sprintf(
			"Your order %s is waiting for payment to complete before the restaurant can begin. "+
				"Reason: %s.", shortID(order.ID), delay.Reason)
	case DelayRestaurantPrep:
		answer = fmt.Sprintf(
			"Your order %s is still being prepared by the restaurant. "+
				"Reason: %s.", shortID(order.ID), delay.Reason)
	case DelayRiderAssign:
		answer = fmt.Sprintf(
			"Your order %s is ready but we have not yet found an available rider. "+
				"Reason: %s.", shortID(order.ID), delay.Reason)
	case DelayRiderTravel:
		answer = fmt.Sprintf(
			"Your order %s has been picked up and the rider is on the way. "+
				"Reason: %s.", shortID(order.ID), delay.Reason)
	case DelayLocationStale:
		answer = fmt.Sprintf(
			"The rider's location for order %s has not been updated recently. "+
				"Reason: %s.", shortID(order.ID), delay.Reason)
	case DelayNone:
		answer = fmt.Sprintf(
			"Your order %s is progressing normally with no current delay.", shortID(order.ID))
	default:
		answer = fmt.Sprintf(
			"We could not determine a specific delay reason for order %s from the available data.",
			shortID(order.ID))
	}

	return tools, answer
}

func (s *Service) hasRiderPickedUp(ctx context.Context, order *orders.Order) ([]ToolResult, string) {
	tools := []ToolResult{s.toolGetOrderStatus(order), s.toolGetAssignedRider(ctx, order)}

	var answer string
	switch order.Status {
	case orders.StatusPickedUp, orders.StatusDelivered:
		answer = fmt.Sprintf(
			"Yes — your order %s has been picked up by the rider. Status: %s.",
			shortID(order.ID), order.Status)
	case orders.StatusReady:
		answer = fmt.Sprintf(
			"Not yet — your order %s is READY and waiting for a rider to pick it up.",
			shortID(order.ID))
	default:
		answer = fmt.Sprintf(
			"Your order %s has not been picked up yet. Status: %s.",
			shortID(order.ID), order.Status)
	}
	return tools, answer
}

func (s *Service) estimatedDelivery(ctx context.Context, order *orders.Order) ([]ToolResult, string) {
	tools := []ToolResult{s.toolGetOrderDetails(order)}
	etaTool := s.toolCalculateETA(ctx, order)
	tools = append(tools, etaTool)

	var answer string
	if etaTool.Status == "ok" {
		eta, _ := etaTool.Data["eta_minutes"].(int)
		answer = fmt.Sprintf(
			"The estimated delivery time for order %s is about %d minutes. "+
				"This is a straight-line estimate, not a traffic-aware prediction.",
			shortID(order.ID), eta)
	} else {
		msg, _ := etaTool.Data["message"].(string)
		answer = fmt.Sprintf(
			"No delivery estimate is available for order %s right now. %s",
			shortID(order.ID), msg)
	}
	return tools, answer
}

// --- delay classification --------------------------------------------------

// classifyDelay uses deterministic rules over actual timestamps and events.
func (s *Service) classifyDelay(ctx context.Context, order *orders.Order, tools []ToolResult) *DelayClass {
	// Terminal: no delay.
	if order.Status == orders.StatusDelivered {
		return &DelayClass{Category: DelayNone, Reason: "order has been delivered"}
	}
	if order.Status == orders.StatusCancelled {
		return &DelayClass{Category: DelayNone, Reason: "order was cancelled"}
	}

	now := time.Now()

	switch order.Status {
	case orders.StatusPlaced:
		age := now.Sub(order.CreatedAt)
		if age > 10*time.Minute {
			return &DelayClass{
				Category: DelayPayment,
				Reason: fmt.Sprintf(
					"order has been waiting %d minutes for payment confirmation",
					int(age.Minutes())),
			}
		}
		return &DelayClass{Category: DelayNone, Reason: "order just placed, payment pending"}

	case orders.StatusAccepted:
		age := now.Sub(order.CreatedAt)
		if age > 25*time.Minute {
			return &DelayClass{
				Category: DelayRestaurantPrep,
				Reason: fmt.Sprintf(
					"restaurant has been preparing for %d minutes",
					int(age.Minutes())),
			}
		}
		return &DelayClass{Category: DelayNone, Reason: "restaurant is preparing the order"}

	case orders.StatusReady:
		// How long since READY? That is the assignment delay.
		var readyAt time.Time
		for _, t := range tools {
			if t.Tool != "GetOrderTimeline" {
				continue
			}
			rawList, _ := t.Data["timeline"].([]any)
			for _, item := range rawList {
				e, ok := item.(map[string]any)
				if !ok {
					continue
				}
				if et, _ := e["event_type"].(string); et != "STATUS_READY" {
					continue
				}
				switch ts := e["created_at"].(type) {
				case time.Time:
					readyAt = ts
				case string:
					if parsed, err := time.Parse(time.RFC3339, ts); err == nil {
						readyAt = parsed
					}
				}
			}
		}
		if readyAt.IsZero() {
			readyAt = order.CreatedAt
		}
		wait := now.Sub(readyAt)
		if wait > 5*time.Minute {
			return &DelayClass{
				Category: DelayRiderAssign,
				Reason: fmt.Sprintf(
					"order has been ready for %d minutes awaiting a rider",
					int(wait.Minutes())),
			}
		}
		return &DelayClass{Category: DelayNone, Reason: "looking for a rider"}

	case orders.StatusPickedUp:
		// Check location freshness first.
		if order.AssignedRiderID != nil {
			_, at, err := s.riders.GetLocation(ctx, *order.AssignedRiderID)
			if err != nil {
				return &DelayClass{
					Category: DelayLocationStale,
					Reason:   "rider location has not been updated recently",
				}
			}
			if time.Since(at) > 60*time.Second {
				return &DelayClass{
					Category: DelayLocationStale,
					Reason: fmt.Sprintf(
						"rider location is %d seconds old",
						int(time.Since(at).Seconds())),
				}
			}
		}
		return &DelayClass{
			Category: DelayRiderTravel,
			Reason:   "rider is travelling to the delivery address",
		}
	}

	return &DelayClass{Category: DelayUnknown, Reason: "unable to classify delay from available data"}
}

// GetTimeline is a convenience accessor on orders.Service used by support.
// (Defined in the orders service; this documents the dependency.)
func shortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}
