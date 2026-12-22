# The version and the commit of a build come from git and go into the binary
# through the linker; "unifraud version" prints them.
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  := $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
LDFLAGS := -X main.version=$(VERSION) -X main.commit=$(COMMIT)

.PHONY: build test lint

# Builds the binary into bin/unifraud.
build:
	go build -ldflags "$(LDFLAGS)" -o bin/unifraud ./cmd/unifraud

# The race detector is always on.
test:
	go test -race ./...

lint:
	go vet ./...
