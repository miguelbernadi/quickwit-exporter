.PHONY: all build test test-race lint mutation coverage clean help

# Binary name
BINARY_NAME=quickwit-exporter
BUILD_DIR=.
CMD_DIR=cmd/exporter

# Go parameters
GOCMD=go
GOBUILD=$(GOCMD) build
GOTEST=$(GOCMD) test
GOCLEAN=$(GOCMD) clean
GOMOD=$(GOCMD) mod

# Default target
all: lint test build

## help: Show this help message
help:
	@echo "Available targets:"
	@echo "  make build       - Build the binary"
	@echo "  make test        - Run tests with race detection"
	@echo "  make test-race   - Run tests with race detection (alias for test)"
	@echo "  make lint        - Run golangci-lint"
	@echo "  make mutation    - Run mutation testing with go-mutesting"
	@echo "  make coverage    - Generate test coverage report"
	@echo "  make clean       - Clean build artifacts"
	@echo "  make all         - Run lint, test, and build"
	@echo "  make ci          - Run all checks (lint, test, mutation, build)"

## build: Build the binary
build:
	@echo "Building $(BINARY_NAME)..."
	$(GOBUILD) -o $(BUILD_DIR)/$(BINARY_NAME) $(CMD_DIR)/main.go
	@echo "Binary built: $(BUILD_DIR)/$(BINARY_NAME)"

## test: Run tests with race detection
test: test-race

## test-race: Run tests with race detection
test-race:
	@echo "Running tests with race detection..."
	$(GOTEST) -race -timeout 30s ./...

## lint: Run golangci-lint
lint:
	@echo "Running linters..."
	golangci-lint run ./...

## mutation: Run mutation testing
mutation:
	@echo "Running mutation tests..."
	@which go-mutesting > /dev/null || (echo "go-mutesting not found. Install with: go install github.com/zimmski/go-mutesting/cmd/go-mutesting@latest" && exit 1)
	go-mutesting ./internal/...

## coverage: Generate test coverage report
coverage:
	@echo "Generating coverage report..."
	$(GOTEST) -race -coverprofile=coverage.out ./...
	$(GOCMD) tool cover -func=coverage.out
	@echo ""
	@echo "For HTML report, run: go tool cover -html=coverage.out"

## clean: Clean build artifacts
clean:
	@echo "Cleaning..."
	$(GOCLEAN)
	rm -f $(BUILD_DIR)/$(BINARY_NAME)
	rm -f coverage.out
	rm -f report.json
	rm -rf output/
	@echo "Clean complete"

## ci: Run all checks for CI
ci: lint test mutation build
	@echo "All CI checks passed!"

## tidy: Tidy go modules
tidy:
	@echo "Tidying go modules..."
	$(GOMOD) tidy
