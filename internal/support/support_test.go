package support

import (
	"strings"
	"testing"
)

func TestClassifyIntent(t *testing.T) {
	cases := []struct {
		question string
		want     string
	}{
		// Order-status questions.
		{"Where is my order?", "where_is_my_order"},
		{"where is my food?", "where_is_my_order"},
		{"what's the status?", "where_is_my_order"},
		{"my order status", "where_is_my_order"},

		// Delay questions.
		{"Why is it late?", "why_is_it_late"},
		{"why is this taking so long?", "why_is_it_late"},
		{"why is my order delayed?", "why_is_it_late"},

		// Pickup questions.
		{"Has my rider picked it up?", "has_rider_picked_up"},
		{"did they pick up my food?", "has_rider_picked_up"},

		// ETA questions.
		{"What is the ETA?", "estimated_delivery"},
		{"When will it arrive?", "estimated_delivery"},
		{"how long will it take?", "estimated_delivery"},
		{"estimated delivery time?", "estimated_delivery"},

		// Greets are NOT order questions. They must never be answered with a
		// fabricated order status.
		{"hello", "greeting"},
		{"Hi", "greeting"},
		{"hey there", "unsupported_question"}, // multi-word, not a bare greeting
		{"thanks", "greeting"},

		// Unrelated questions must not invent a status either.
		{"what is the meaning of life", "unsupported_question"},
		{"tell me a joke", "unsupported_question"},
		{"", "unsupported_question"},
		{"   ", "unsupported_question"},
	}
	for _, c := range cases {
		got := classifyIntent(c.question)
		if got != c.want {
			t.Errorf("classifyIntent(%q) = %q, want %q", c.question, got, c.want)
		}
	}
}

// TestUnsupportedIntentNeverFabricatesStatus pins the core M7 guarantee:
// a question that is not about the order must not produce an invented status.
func TestUnsupportedIntentNeverFabricatesStatus(t *testing.T) {
	// classifyIntent is the gate. Anything it marks greeting/unsupported must
	// not reach the order-status answer path.
	for _, q := range []string{"hello", "sup", "tell me about bitcoin", "hi"} {
		intent := classifyIntent(q)
		if intent == "where_is_my_order" || intent == "why_is_it_late" {
			t.Errorf("classifyIntent(%q) = %q — a non-order question must not map to an order answer",
				q, intent)
		}
	}
}

func TestDelayCategories(t *testing.T) {
	cats := []string{
		DelayRestaurantPrep,
		DelayRiderAssign,
		DelayRiderTravel,
		DelayPayment,
		DelayLocationStale,
		DelayNone,
		DelayUnknown,
	}
	for _, c := range cats {
		if c == "" {
			t.Error("delay category must not be empty")
		}
		if !strings.Contains(strings.ToUpper(c), "_") && c != DelayUnknown && c != DelayNone {
			t.Errorf("delay category %q should use UPPER_SNAKE_CASE", c)
		}
	}
}

func TestShortID(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"12345678-1234-1234-1234-123456789012", "12345678"},
		{"short", "short"},
		{"", ""},
		{"12345678", "12345678"},
	}
	for _, c := range cases {
		if got := shortID(c.in); got != c.want {
			t.Errorf("shortID(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}
