# ---- build stage ----
# Must match the `go` directive in go.mod (currently 1.27.5).
FROM golang:1.27-alpine AS builder

WORKDIR /build

# Cache dependencies.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /bin/api    ./cmd/api
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /bin/worker ./cmd/worker

# ---- runtime stage ----
FROM alpine:3.20

RUN apk --no-cache add ca-certificates tzdata

# Non-root user.
RUN addgroup -S tomato && adduser -S tomato -G tomato

WORKDIR /app

COPY --from=builder /bin/api    /app/api
COPY --from=builder /bin/worker /app/worker
# The OpenAPI spec is embedded in the api binary (internal/httpserver/openapi.yaml),
# so it does not need to be copied separately here.
COPY migrations                 /app/migrations

USER tomato

# Default to the API; override CMD for the worker.
CMD ["/app/api"]
