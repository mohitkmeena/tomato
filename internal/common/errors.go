package common

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
)

// Error codes used consistently across the API.
const (
	CodeValidation          = "VALIDATION_ERROR"
	CodeUnauthenticated     = "UNAUTHENTICATED"
	CodeForbidden           = "FORBIDDEN"
	CodeNotFound            = "NOT_FOUND"
	CodeConflict            = "CONFLICT"
	CodeInvalidTransition   = "INVALID_STATE_TRANSITION"
	CodeIdempotencyKeyReuse = "IDEMPOTENCY_KEY_REUSED"
	CodePaymentRequired     = "PAYMENT_REQUIRED"
	CodeOfferExpired        = "OFFER_EXPIRED"
	CodeOfferNotFound       = "OFFER_NOT_FOUND"
	CodeRateLimited         = "RATE_LIMITED"
	CodePayloadTooLarge     = "PAYLOAD_TOO_LARGE"
	CodeInternal            = "INTERNAL"
	CodeBadRequest          = "BAD_REQUEST"
)

// APIError is the single error type the HTTP layer understands.
type APIError struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
	status  int
	err     error
}

// Error implements the error interface.
func (e *APIError) Error() string {
	if e.err != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.err)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// Unwrap exposes the wrapped error for errors.Is/As.
func (e *APIError) Unwrap() error { return e.err }

// HTTPStatus returns the status code for this error.
func (e *APIError) HTTPStatus() int {
	if e.status != 0 {
		return e.status
	}
	return statusForCode(e.Code)
}

// WithDetails attaches structured detail fields.
func (e *APIError) WithDetails(d map[string]any) *APIError {
	cp := *e
	cp.Details = d
	return &cp
}

// WithError wraps an underlying cause (never exposed to clients).
func (e *APIError) WithError(err error) *APIError {
	cp := *e
	cp.err = err
	return &cp
}

// New builds an APIError with an explicit status code.
func New(code, message string, status int) *APIError {
	return &APIError{Code: code, Message: message, status: status}
}

// --- constructors for the common cases ---

func Validation(msg string) *APIError {
	return New(CodeValidation, msg, http.StatusBadRequest)
}

func Unauthenticated(msg string) *APIError {
	if msg == "" {
		msg = "authentication required"
	}
	return New(CodeUnauthenticated, msg, http.StatusUnauthorized)
}

func Forbidden(msg string) *APIError {
	if msg == "" {
		msg = "you do not have permission to perform this action"
	}
	return New(CodeForbidden, msg, http.StatusForbidden)
}

func NotFound(resource string) *APIError {
	return New(CodeNotFound, fmt.Sprintf("%s not found", resource), http.StatusNotFound)
}

func Conflict(code, msg string) *APIError {
	return New(code, msg, http.StatusConflict)
}

func InvalidTransition(from, to string, allowed []string) *APIError {
	msg := fmt.Sprintf("order cannot transition from %s to %s", from, to)

	details := map[string]any{"from": from, "to": to}
	if len(allowed) > 0 {
		details["allowed_next_states"] = allowed
	}

	// A common mistake is skipping the payment webhook, which is the only
	// thing that can move PLACED -> ACCEPTED. Say so explicitly rather than
	// leaving the caller to infer it from the state machine.
	if from == "PLACED" && (to == "READY" || to == "ACCEPTED") {
		msg += "; the order must be paid first via POST /api/payments/webhook, " +
			"which is the only path that sets ACCEPTED"
	}

	return New(CodeInvalidTransition, msg, http.StatusConflict).WithDetails(details)
}

func IdempotencyKeyReused() *APIError {
	return New(CodeIdempotencyKeyReuse,
		"idempotency key was already used with a different request body",
		http.StatusConflict)
}

func PaymentRequired(msg string) *APIError {
	return New(CodePaymentRequired, msg, http.StatusConflict)
}

func OfferExpired() *APIError {
	return New(CodeOfferExpired, "offer has expired and can no longer be accepted", http.StatusConflict)
}

func RateLimited() *APIError {
	return New(CodeRateLimited, "too many requests", http.StatusTooManyRequests)
}

func Internal(err error) *APIError {
	return New(CodeInternal, "an internal error occurred", http.StatusInternalServerError).WithError(err)
}

func BadRequest(msg string) *APIError {
	return New(CodeBadRequest, msg, http.StatusBadRequest)
}

func statusForCode(code string) int {
	switch code {
	case CodeValidation, CodeBadRequest:
		return http.StatusBadRequest
	case CodeUnauthenticated:
		return http.StatusUnauthorized
	case CodeForbidden:
		return http.StatusForbidden
	case CodeNotFound, CodeOfferNotFound:
		return http.StatusNotFound
	case CodeConflict, CodeInvalidTransition, CodeIdempotencyKeyReuse,
		CodePaymentRequired, CodeOfferExpired:
		return http.StatusConflict
	case CodeRateLimited:
		return http.StatusTooManyRequests
	case CodePayloadTooLarge:
		return http.StatusRequestEntityTooLarge
	default:
		return http.StatusInternalServerError
	}
}

// ErrorBody is the wire format every error response uses.
type ErrorBody struct {
	Error APIError `json:"error"`
}

// WriteError renders err as the standard JSON envelope.
func WriteError(w http.ResponseWriter, err error) {
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		apiErr = Internal(err)
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(apiErr.HTTPStatus())

	// Do not leak internal error details to clients.
	public := *apiErr
	public.err = nil
	_ = json.NewEncoder(w).Encode(ErrorBody{Error: public})
}

// WriteJSON renders a success payload with the given status.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if v == nil {
		return
	}
	_ = json.NewEncoder(w).Encode(v)
}
