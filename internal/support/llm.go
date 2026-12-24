package support

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// LLMClient turns a question plus grounded tool access into a natural answer.
//
// This is an interface so the deterministic pipeline can be used when no
// model is configured, and so tests can inject a stub.
type LLMClient interface {
	// Answer runs a tool-use loop: the model decides which grounded tools to
	// call, we execute them against real state, and the model composes a
	// reply from those results alone.
	Answer(ctx context.Context, req LLMRequest) (*LLMAnswer, error)
}

// LLMRequest carries everything the model is allowed to see.
type LLMRequest struct {
	// Question is the customer's free-text question.
	Question string
	// OrderID scopes the conversation to one order.
	OrderID string
	// Status is the authoritative current status, passed as context so the
	// model never has to guess it.
	Status string
	// Execute runs a named grounded tool and returns its result. This is the
	// ONLY way the model can learn facts about the order.
	Execute func(ctx context.Context, tool string, args map[string]any) (ToolResult, error)
}

// LLMAnswer is what the model produced.
type LLMAnswer struct {
	// Text is the customer-facing reply.
	Text string
	// Intent is a short label the model assigns (where_is_my_order, ...).
	Intent string
	// Tools lists every grounded tool actually executed, in order.
	Tools []ToolResult
}

// --- Anthropic Messages API -------------------------------------------------
//
// Deliberately a thin hand-rolled client against the Messages API rather than
// a large SDK: the tool-use loop is small, and this keeps go.mod lean.

const (
	defaultModel      = "claude-haiku-5-5"
	anthropicVersion  = "2023-06-01"
	anthropicEndpoint = "https://api.anthropic.com/v1/messages"
	maxToolTurns      = 8
)

// AnthropicClient implements LLMClient using the Anthropic Messages API.
type AnthropicClient struct {
	apiKey  string
	model   string
	http    *http.Client
	verbose bool
}

// NewAnthropicClient builds a client. apiKey must be non-empty.
func NewAnthropicClient(apiKey, model string) *AnthropicClient {
	if model == "" {
		model = defaultModel
	}
	return &AnthropicClient{
		apiKey: apiKey,
		model:  model,
		http:   &http.Client{Timeout: 25 * time.Second},
	}
}

// toolSpec is the schema the model sees for a grounded tool.
type toolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

// recordAnswerTool is how the model terminates the loop. Instead of parsing
// free-form prose, we ask it to call this tool with its final reply — so the
// answer and its intent are structured, and it cannot "forget" to answer.
const recordAnswerTool = "record_answer"

func toolSpecs() []toolSpec {
	emptyObj := json.RawMessage(`{"type":"object","properties":{},"required":[]}`)

	return []toolSpec{
		{
			Name:        "GetOrderDetails",
			Description: "Returns the order id, status, total, restaurant and created_at. Use this first whenever you need to know anything about the order.",
			InputSchema: emptyObj,
		},
		{
			Name:        "GetOrderStatus",
			Description: "Returns only the current status of the order (PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED).",
			InputSchema: emptyObj,
		},
		{
			Name:        "GetAssignedRider",
			Description: "Returns the assigned rider id, or not_found if no rider has been assigned yet.",
			InputSchema: emptyObj,
		},
		{
			Name:        "GetLatestRiderLocation",
			Description: "Returns the rider's most recent GPS position and how old it is. Call after GetAssignedRider; requires a rider_id argument. Returns unavailable if the rider has not pinged recently.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"rider_id":{"type":"string"}},"required":["rider_id"]}`),
		},
		{
			Name:        "CalculateETA",
			Description: "Returns the estimated delivery time in minutes and its basis. Returns unavailable when no rider is assigned or the rider location is unknown. This is a straight-line estimate, not a traffic-aware prediction.",
			InputSchema: emptyObj,
		},
		{
			Name:        "GetOrderTimeline",
			Description: "Returns the chronological event history for the order (status changes, payment, offers).",
			InputSchema: emptyObj,
		},
		{
			Name:        recordAnswerTool,
			Description: "Final step. Records the reply to send to the customer. Call this exactly once, after you have gathered any facts you need. Do not state facts you did not read from a tool.",
			InputSchema: json.RawMessage(`{
				"type":"object",
				"properties":{
					"answer":{"type":"string","description":"The customer-facing reply in plain English."},
					"intent":{"type":"string","description":"One of: where_is_my_order, why_is_it_late, has_rider_picked_up, estimated_delivery, general_conversation, unsupported_question."},
					"asked_about_order":{"type":"boolean","description":"True if the question was actually about this order's status, delay, pickup or ETA. False for greetings and unrelated questions."}
				},
				"required":["answer","intent","asked_about_order"]
			}`),
		},
	}
}

const systemPrompt = `You are Tomato support, the help desk for a food delivery service.

You are answering ONE customer question about ONE order.

## Hard rules
1. Every factual claim must come from a tool result. Never invent a status, rider location, ETA, timeline event or amount.
2. If a tool returns "not_found" or "unavailable", say so plainly — e.g. "no rider has been assigned yet", "the rider's location is not available right now".
3. If you were not given a fact, do not state it. "I don't have that information" is a correct answer.
4. Do not explain your tool calls to the customer. Just answer them.
5. Answer in plain English, one short paragraph. No markdown, no bullet lists, no code.

## Order statuses
- PLACED: order created, waiting for payment
- ACCEPTED: payment succeeded, restaurant preparing
- READY: food ready, waiting for a rider
- PICKED_UP: rider has the food and is on the way
- DELIVERED: completed
- CANCELLED: cancelled

## What you can help with
Where the order is, why it is late, whether the rider has picked it up, and the estimated delivery time.

## Greetings and unrelated questions
If the customer greets you or asks something unrelated to this order, do NOT invent order details. Greet them back and briefly say what you can help with. Call ${recordAnswerTool} with asked_about_order=false and intent=general_conversation (or unsupported_question).

## How to work
- Use tools to look up anything you are about to claim.
- Do not repeat the same tool twice.
- When you have what you need, call ${recordAnswerTool} exactly once and stop.`

// Answer runs the tool-use loop.
func (c *AnthropicClient) Answer(ctx context.Context, req LLMRequest) (*LLMAnswer, error) {
	type msg struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	}

	messages := []msg{{
		Role:    "user",
		Content: mustJSON(fmt.Sprintf("Order: %s\nQuestion: %s", req.OrderID, req.Question)),
	}}

	var executed []ToolResult

	for turn := 0; turn < maxToolTurns; turn++ {
		payload := map[string]any{
			"model":      c.model,
			"max_tokens": 1024,
			"system":     systemPrompt,
			"messages":   messages,
			"tools":      toolSpecs(),
		}

		resp, err := c.post(ctx, payload)
		if err != nil {
			return nil, err
		}

		// The API returns {id, role, content:[blocks], model, stop_reason, ...}.
		// Only `content` is a valid message payload for the next turn — echoing
		// the whole response back would be rejected.
		var body struct {
			Content []json.RawMessage `json:"content"`
		}
		if err := json.Unmarshal(resp, &body); err != nil {
			return nil, fmt.Errorf("decode model response: %w", err)
		}

		// Parse the blocks we need to act on.
		var toolUses []struct {
			ID   string
			Name string
			Args map[string]any
		}
		var textOnly string
		for _, raw := range body.Content {
			var blk struct {
				Type  string          `json:"type"`
				Text  string          `json:"text,omitempty"`
				ID    string          `json:"id,omitempty"`
				Name  string          `json:"name,omitempty"`
				Input json.RawMessage `json:"input,omitempty"`
			}
			if err := json.Unmarshal(raw, &blk); err != nil {
				continue
			}
			switch blk.Type {
			case "text":
				textOnly += blk.Text
			case "tool_use":
				args := map[string]any{}
				if len(blk.Input) > 0 {
					_ = json.Unmarshal(blk.Input, &args)
				}
				toolUses = append(toolUses, struct {
					ID   string
					Name string
					Args map[string]any
				}{ID: blk.ID, Name: blk.Name, Args: args})
			}
		}

		// No tool calls: the model answered directly. Use that text as the reply.
		if len(toolUses) == 0 {
			return &LLMAnswer{Text: textOnly, Intent: "unknown", Tools: executed}, nil
		}

		type toolResultBlock struct {
			Type      string `json:"type"`
			ToolUseID string `json:"tool_use_id"`
			Content   string `json:"content"`
			IsError   bool   `json:"is_error,omitempty"`
		}
		var results []toolResultBlock
		var captured *LLMAnswer

		for _, tu := range toolUses {
			if tu.Name == recordAnswerTool {
				ans, _ := tu.Args["answer"].(string)
				intent, _ := tu.Args["intent"].(string)
				captured = &LLMAnswer{Text: ans, Intent: intent, Tools: executed}
				results = append(results, toolResultBlock{
					Type:      "tool_result",
					ToolUseID: tu.ID,
					Content:   "ok",
				})
				continue
			}

			res, err := req.Execute(ctx, tu.Name, tu.Args)
			if err != nil {
				results = append(results, toolResultBlock{
					Type:      "tool_result",
					ToolUseID: tu.ID,
					Content:   fmt.Sprintf("error: %v", err),
					IsError:   true,
				})
				continue
			}
			executed = append(executed, res)
			results = append(results, toolResultBlock{
				Type:      "tool_result",
				ToolUseID: tu.ID,
				Content:   string(mustJSON(res.Data)),
			})
		}

		if captured != nil {
			captured.Tools = executed
			return captured, nil
		}

		// Continue: the assistant turn is its content blocks (not the raw
		// response envelope), followed by the tool results as a user turn.
		messages = append(messages,
			msg{Role: "assistant", Content: mustJSON(body.Content)},
			msg{Role: "user", Content: mustJSON(results)},
		)
	}

	return &LLMAnswer{
		Text:   "I could not finish looking that up. Please try again.",
		Intent: "unsupported_question",
		Tools:  executed,
	}, nil
}

func (c *AnthropicClient) post(ctx context.Context, payload map[string]any) (json.RawMessage, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, anthropicEndpoint, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("x-api-key", c.apiKey)
	req.Header.Set("anthropic-version", anthropicVersion)

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("llm request: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("llm returned %d: %s", resp.StatusCode, truncate(string(body), 300))
	}
	return json.RawMessage(body), nil
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return b
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
