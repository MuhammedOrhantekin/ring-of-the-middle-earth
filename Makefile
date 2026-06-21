.PHONY: up down test test-race

# Start the entire system (Kafka cluster, Streams topologies, Go engines, nginx).
up:
	docker compose up --build -d

# Stop all containers and remove volumes.
down:
	docker compose down -v

# Run all pure-Go unit tests without Docker or Kafka. Covers the tests/ package
# plus the internal/ unit tests (config parsing, available-orders, etc.).
# cmd/server is excluded because it requires CGo (librdkafka).
test:
	cd option-b && go test ./internal/... ./tests/...

# Run tests with the race detector (spec B7/B9). The race detector needs CGo, so
# this builds inside a container with a C toolchain and the musl-tagged bundled
# librdkafka — mirroring option-b/Dockerfile.
test-race:
	docker run --rm -v "$(CURDIR)/option-b://src" -w //src golang:1.22-alpine \
		sh -c "apk add --no-cache gcc musl-dev pkgconfig && go test -race -tags musl ./tests/..."
