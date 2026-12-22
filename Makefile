.PHONY: up down reset build test lint fmt

# Built with the module's Go version: a golangci-lint built with an older one refuses to run.
GOLANGCI_LINT := GOTOOLCHAIN=go1.27.0 go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0

up:
	docker compose up -d --build --wait

down:
	docker compose down

reset:
	docker compose down --volumes

build:
	go build -o bin/ ./cmd/...

test:
	go test -race ./...

lint:
	$(GOLANGCI_LINT) run

fmt:
	$(GOLANGCI_LINT) fmt
