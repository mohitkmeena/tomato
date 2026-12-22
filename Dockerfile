# ---- build stage ----
FROM golang:1.24-alpine AS builder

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
COPY migrations                 /app/migrations
COPY api                        /app/api

USER tomato

# Default to the API; override CMD for the worker.
CMD ["/app/api"]
