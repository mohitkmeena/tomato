package common

import (
	"regexp"
	"strings"
)

// uuidPattern matches a canonical 8-4-4-4-12 lowercase hex UUID.
// We validate the shape before the value ever reaches a UUID column, so a
// malformed id is a client error rather than a driver-level 500.
var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// NormalizeUUID lowercases and validates a UUID string, returning the
// canonical form.
//
// Common failure cases we deliberately catch:
//   - "" or "null" or "undefined" (an unset Postman/JS variable, or a JSON
//     null that got stringified into a path segment)
//   - arbitrary text like "abc"
//   - a valid UUID with braces or mixed case (normalised, not rejected)
func NormalizeUUID(raw string) (string, error) {
	s := strings.TrimSpace(strings.ToLower(strings.Trim(raw, "{}")))

	if s == "" || s == "null" || s == "undefined" || s == "nil" {
		return "", Validation("a valid id is required")
	}
	if !uuidPattern.MatchString(s) {
		return "", Validation("id must be a valid UUID")
	}
	return s, nil
}
