package orders

import "fmt"

// Status is the order lifecycle state.
type Status string

const (
	StatusPlaced    Status = "PLACED"
	StatusAccepted  Status = "ACCEPTED"
	StatusReady     Status = "READY"
	StatusPickedUp  Status = "PICKED_UP"
	StatusDelivered Status = "DELIVERED"
	StatusCancelled Status = "CANCELLED"
)

// Terminal states never transition further.
func (s Status) Terminal() bool {
	return s == StatusDelivered || s == StatusCancelled
}

// Cancellable reports whether ordinary cancellation is still allowed.
// READY and later are committed to a delivery and cannot be cancelled.
func (s Status) Cancellable() bool {
	return s == StatusPlaced || s == StatusAccepted
}

// transitions is the complete legal edge set.
//
// PLACED -> ACCEPTED is driven exclusively by a verified payment webhook
// (M6: "never accept an order before payment succeeds"). The restaurant
// cannot perform this transition.
var transitions = map[Status]map[Status]struct{}{
	StatusPlaced: {
		StatusAccepted:  {}, // payment webhook only
		StatusCancelled: {}, // customer or admin
	},
	StatusAccepted: {
		StatusReady:     {}, // restaurant
		StatusCancelled: {}, // customer or admin, before READY
	},
	StatusReady: {
		StatusPickedUp: {}, // rider
	},
	StatusPickedUp: {
		StatusDelivered: {}, // rider
	},
	StatusDelivered: {},
	StatusCancelled: {},
}

// CanTransition reports whether from -> to is legal and why not when it is not.
func CanTransition(from, to Status) (bool, string) {
	if from == to {
		return false, "order is already in status " + string(from)
	}
	next, ok := transitions[from]
	if !ok {
		return false, fmt.Sprintf("unknown source status %q", from)
	}
	if _, ok := next[to]; !ok {
		return false, fmt.Sprintf("order cannot transition from %s to %s", from, to)
	}
	return true, ""
}

// NextStatuses lists the legal successors of from, in a stable order so the
// value is safe to embed in an API error response.
func NextStatuses(from Status) []Status {
	out := make([]Status, 0, 2)
	for _, to := range []Status{
		StatusAccepted, StatusReady, StatusPickedUp, StatusDelivered, StatusCancelled,
	} {
		if _, ok := transitions[from][to]; ok {
			out = append(out, to)
		}
	}
	return out
}

// StatusStrings converts statuses to strings for JSON encoding.
func StatusStrings(in []Status) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		out = append(out, string(s))
	}
	return out
}

// ValidateTransition is the guard every status write must pass through.
func ValidateTransition(from, to Status) error {
	ok, reason := CanTransition(from, to)
	if !ok {
		return &transitionError{from: from, to: to, reason: reason}
	}
	return nil
}

type transitionError struct {
	from, to Status
	reason   string
}

func (e *transitionError) Error() string {
	return e.reason
}

func (e *transitionError) From() Status { return e.from }
func (e *transitionError) To() Status   { return e.to }
