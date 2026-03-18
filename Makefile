## p2p-node Makefile
## Requires: go 1.22+, golangci-lint (optional)

BINARY      := p2p-node
CMD         := ./cmd/node
BUILD_FLAGS := -trimpath -ldflags="-s -w"
GOFLAGS     := GOPROXY=direct GONOSUMDB="*" GOFLAGS="-mod=mod"

.PHONY: all build run test test-race lint tidy clean help

all: build

## build: compile the binary into ./bin/
build:
	@mkdir -p bin
	$(GOFLAGS) go build $(BUILD_FLAGS) -o bin/$(BINARY) $(CMD)
	@echo "✓ built bin/$(BINARY)"

## run: run the node (pass ARGS="..." to add flags)
run:
	$(GOFLAGS) go run $(CMD) $(ARGS)

## run-debug: run with verbose logging
run-debug:
	$(GOFLAGS) go run $(CMD) -level debug $(ARGS)

## run-two: open two nodes in background for local testing
run-two:
	$(GOFLAGS) go run $(CMD) -port 14001 -level debug &
	sleep 1
	$(GOFLAGS) go run $(CMD) -port 14002 -level debug

## test: run all tests
test:
	$(GOFLAGS) go test ./... -v -count=1

## test-race: run all tests with race detector
test-race:
	$(GOFLAGS) go test -race ./... -v -count=1

## test-unit: run only unit tests (no integration tags)
test-unit:
	$(GOFLAGS) go test ./internal/... ./pkg/... -v -count=1

## tidy: update go.mod and go.sum
tidy:
	$(GOFLAGS) go mod tidy

## lint: run golangci-lint (must be installed)
lint:
	golangci-lint run ./...

## vet: run go vet
vet:
	$(GOFLAGS) go vet ./...

## clean: remove build artifacts
clean:
	rm -rf bin/

## help: show this help
help:
	@grep -E '^## ' Makefile | sed 's/## /  /'
