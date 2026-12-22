package httpserver

import _ "embed"

//go:embed openapi.yaml
var openapiYAML string

// openapiSpec is served at /api/openapi.yaml.
var openapiSpec = []byte(openapiYAML)
