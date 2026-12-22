package orders

import (
	"testing"
)

// TestCanTransition checks every pair of statuses for correct legality.
func TestCanTransition(t *testing.T) {
	cases := []struct {
		from, to Status
		legal    bool
	}{
		// Happy path forward.
		{StatusPlaced, StatusAccepted, true},
		{StatusAccepted, StatusReady, true},
		{StatusReady, StatusPickedUp, true},
		{StatusPickedUp, StatusDelivered, true},

		// Cancellations.
		{StatusPlaced, StatusCancelled, true},
		{StatusAccepted, StatusCancelled, true},

		// Illegal forward jumps.
		{StatusPlaced, StatusReady, false},
		{StatusPlaced, StatusPickedUp, false},
		{StatusPlaced, StatusDelivered, false},
		{StatusAccepted, StatusPickedUp, false},
		{StatusAccepted, StatusDelivered, false},
		{StatusReady, StatusDelivered, false},

		// Illegal backwards.
		{StatusAccepted, StatusPlaced, false},
		{StatusReady, StatusAccepted, false},
		{StatusReady, StatusPlaced, false},
		{StatusPickedUp, StatusReady, false},
		{StatusDelivered, StatusPickedUp, false},

		// READY and later cannot be cancelled.
		{StatusReady, StatusCancelled, false},
		{StatusPickedUp, StatusCancelled, false},
		{StatusDelivered, StatusCancelled, false},

		// Terminal states cannot transition.
		{StatusDelivered, StatusPlaced, false},
		{StatusDelivered, StatusAccepted, false},
		{StatusDelivered, StatusReady, false},
		{StatusCancelled, StatusPlaced, false},
		{StatusCancelled, StatusAccepted, false},
		{StatusCancelled, StatusReady, false},

		// Self transitions are never legal.
		{StatusPlaced, StatusPlaced, false},
		{StatusAccepted, StatusAccepted, false},
		{StatusReady, StatusReady, false},
		{StatusPickedUp, StatusPickedUp, false},
		{StatusDelivered, StatusDelivered, false},
		{StatusCancelled, StatusCancelled, false},
	}

	for _, c := range cases {
		ok, reason := CanTransition(c.from, c.to)
		if ok != c.legal {
			t.Errorf("CanTransition(%s, %s) = %v (%s), want %v",
				c.from, c.to, ok, reason, c.legal)
		}
	}
}

func TestStatusTerminal(t *testing.T) {
	terminals := map[Status]bool{
		StatusPlaced:    false,
		StatusAccepted:  false,
		StatusReady:     false,
		StatusPickedUp:  false,
		StatusDelivered: true,
		StatusCancelled: true,
	}
	for s, want := range terminals {
		if got := s.Terminal(); got != want {
			t.Errorf("Status(%s).Terminal() = %v, want %v", s, got, want)
		}
	}
}

func TestStatusCancellable(t *testing.T) {
	cases := map[Status]bool{
		StatusPlaced:    true,
		StatusAccepted:  true,
		StatusReady:     false,
		StatusPickedUp:  false,
		StatusDelivered: false,
		StatusCancelled: false,
	}
	for s, want := range cases {
		if got := s.Cancellable(); got != want {
			t.Errorf("Status(%s).Cancellable() = %v, want %v", s, got, want)
		}
	}
}

func TestValidateTransition(t *testing.T) {
	if err := ValidateTransition(StatusPlaced, StatusAccepted); err != nil {
		t.Errorf("expected legal transition, got %v", err)
	}
	if err := ValidateTransition(StatusPlaced, StatusDelivered); err == nil {
		t.Error("expected illegal transition to return error")
	}
}
