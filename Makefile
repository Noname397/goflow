.PHONY: run test race fmt lint lint-fix check tools hooks docker-up docker-down

GOLANGCI_LINT_VERSION ?= v2.16.0

run:
	go run ./cmd/goflow

test:
	go test ./...

race:
	go test -race ./...

# Rewrite every Go file with gofmt + goimports.
fmt:
	golangci-lint fmt

# Report formatting and lint problems without changing files.
lint:
	golangci-lint run

# Apply the fixes the linters know how to make.
lint-fix:
	golangci-lint run --fix

# What CI and the pre-commit hook should pass.
check: lint test

tools:
	go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

# Run fmt + lint before each commit in this clone.
hooks:
	git config core.hooksPath .githooks

docker-up:
	docker compose up -d postgres

docker-down:
	docker compose down -v
