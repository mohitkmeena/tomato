package common

import (
	"encoding/json"
	"net/http"
)

// DecodeBody parses a JSON request body with strict field checking.
// Unknown fields are rejected so clients cannot silently send nonsense.
func DecodeBody(w http.ResponseWriter, r *http.Request, dst any) error {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return Validation("request body is not valid JSON: " + err.Error())
	}
	return nil
}
