package httpserver

import (
	"net/http"

	"github.com/tomato/tomato/internal/common"
)

// decodeBody is the local alias used by handlers.
func decodeBody(w http.ResponseWriter, r *http.Request, dst any) error {
	return common.DecodeBody(w, r, dst)
}
