package httpserver

import (
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/tomato/tomato/internal/common"
)

// decodeBody is the local alias used by handlers.
func decodeBody(w http.ResponseWriter, r *http.Request, dst any) error {
	return common.DecodeBody(w, r, dst)
}

// pathID reads a URL path parameter and validates it as a UUID.
//
// Every handler that takes :id (or :offerId) must go through this, so an
// unparseable identifier is rejected with 400 before it can reach a UUID
// column and surface as a 500 from the database driver.
func pathID(w http.ResponseWriter, r *http.Request, name string) (string, bool) {
	raw := chi.URLParam(r, name)
	id, err := common.NormalizeUUID(raw)
	if err != nil {
		common.WriteError(w, err)
		return "", false
	}
	return id, true
}
