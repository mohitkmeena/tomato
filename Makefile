.PHONY: build test race vet fmt migrate-up migrate-down run-api run-worker docker-build docker-up docker-down clean sim

# --- development -----------------------------------------------------------

build:
	go build ./...

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

tidy:
	go mod tidy

# --- database --------------------------------------------------------------

migrate-up:
	go run ./cmd/api --migrate-only

# --- local run (requires local Postgres + Redis) ---------------------------

run-api:
	go run ./cmd/api

run-worker:
	go run ./cmd/worker

# --- docker ----------------------------------------------------------------

docker-build:
	docker compose build

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down -v

# --- simulator -------------------------------------------------------------

sim:
	go run ./scripts/simulator.go

# --- utility ---------------------------------------------------------------

clean:
	rm -rf bin/
	go clean ./...
