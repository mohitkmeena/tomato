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
		{"Where is my order?", "where_is_my_order"},
		{"where is my food?", "where_is_my_order"},
		{"Why is it late?", "why_is_it_late"},
		{"why is this taking so long?", "why_is_it_late"},
		{"why is my order delayed?", "why_is_it_late"},
		{"Has my rider picked it up?", "has_rider_picked_up"},
		{"did they pick up my food?", "has_rider_picked_up"},
		{"What is the ETA?", "estimated_delivery"},
		{"When will it arrive?", "estimated_delivery"},
		{"how long will it take?", "estimated_delivery"},
		{"estimated delivery time?", "estimated_delivery"},
		{"hello", "where_is_my_order"}, // default fallback
	}
	for _, c := range cases {
		got := classifyIntent(c.question)
		if got != c.want {
			t.Errorf("classifyIntent(%q) = %q, want %q", c.question, got, c.want)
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
