# The version and the commit of a build come from git and go into the binary
# through the linker; "unifraud version" prints them.
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  := $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
LDFLAGS := -X main.version=$(VERSION) -X main.commit=$(COMMIT)

.PHONY: build test test-kafka lint

# Builds the binary into bin/unifraud.
build:
	go build -ldflags "$(LDFLAGS)" -o bin/unifraud ./cmd/unifraud

# The race detector is always on.
test:
	go test -race ./...

# The same tests and those that need a real Kafka. Its addresses come from
# UNIFRAUD_KAFKA_BROKERS, localhost:9092 by default; without a broker the tests
# fail. A result kept from another run would say nothing of the broker, so
# -count=1 turns the cache of results off.
test-kafka:
	go test -race -tags=kafka -count=1 ./...

lint:
	go vet ./...
