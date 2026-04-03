# Variables
APP_NAME=cdc-outbox
DOCKER_COMPOSE=docker compose

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help message
	@echo "Usage: make [target]"
	@echo ""
	@echo "Targets:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

# --- Docker & Infrastructure ---

.PHONY: up
up: ## Start the Docker infrastructure (Postgres, Kafka, Go App) in the background
	$(DOCKER_COMPOSE) up -d

.PHONY: down
down: ## Stop and remove all Docker containers, networks, and volumes
	$(DOCKER_COMPOSE) down -v

.PHONY: watch
watch: ## Start the environment with Docker Native Watch (Live Reload for Go)
	$(DOCKER_COMPOSE) watch

.PHONY: logs
logs: ## Tail the logs of all running containers
	$(DOCKER_COMPOSE) logs -f

.PHONY: logs-go
logs-go: ## Tail the logs of only the Go application
	$(DOCKER_COMPOSE) logs -f go-app

# --- Go Development ---

.PHONY: tidy
tidy: ## Format code and clean up go.mod and go.sum files
	go mod tidy
	go fmt ./...

.PHONY: build
build: ## Compile the Go binary locally into a /bin folder
	@mkdir -p bin
	go build -o bin/$(APP_NAME) ./cmd/relay

.PHONY: test
test: ## Run all Go tests
	go test -v ./... -count=1

.PHONY: clean
clean: ## Remove the compiled local binary
	rm -rf bin/

# --- Code Generation ---

.PHONY: sqlc
sqlc: ## Generate type-safe Go code from SQL files using sqlc
	sqlc generate
	@echo "sqlc generation complete!"

# --- App Interactions ---

.PHONY: trigger-order
trigger-order: ## Hit the local API to trigger an order and generate an outbox event
	curl -s -X POST http://localhost:8080/create-order | jq .

# --- Database Migrations ---

DB_URL="postgres://postgres:postgres@localhost:5432/outbox_db?sslmode=disable"

.PHONY: migrate-create
migrate-create: ## Create a new empty migration file (Usage: make migrate-create name=add_users)
	@if [ -z "$(name)" ]; then echo "Error: Migration name is required. Use: make migrate-create name=my_migration"; exit 1; fi
	migrate create -ext sql -dir sql/migrations $(name)

.PHONY: migrate-up
migrate-up: ## Manually run migrations up
	migrate -path sql/migrations -database $(DB_URL) up

.PHONY: migrate-down
migrate-down: ## Manually roll back the last migration
	migrate -path sql/migrations -database $(DB_URL) down 1

.PHONY: migrate-force
migrate-force: ## Force set migration version if dirty (Usage: make migrate-force v=1)
	@if [ -z "$(v)" ]; then echo "Error: Version is required. Use: make migrate-force v=1"; exit 1; fi
	migrate -path sql/migrations -database $(DB_URL) force $(v)
