# EventFlow developer commands. Run `make help` for the list.
.DEFAULT_GOAL := help
COMPOSE := docker compose

REQUIRED_DOCS := docs/contracts.md docs/failure-model.md \
	docs/adr/ADR-001-transport-http.md \
	docs/adr/ADR-002-event-identity.md \
	docs/adr/ADR-003-delivery-guarantee.md

.PHONY: help env up down clean logs psql check test test-ingest test-agent test-agent-asan test-agent-tsan test-db lint

help: ## List available commands
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-16s %s\n", $$1, $$2}'

env: ## Create .env from .env.example (if missing)
	@test -f .env || (cp .env.example .env && echo "created .env")

up: env ## Build and start services, wait until healthy
	$(COMPOSE) up -d --build --wait

down: ## Stop services, keep data
	$(COMPOSE) down

clean: ## Stop services and DELETE local data volumes
	$(COMPOSE) down -v

logs: ## Follow service logs
	$(COMPOSE) logs -f

psql: ## Open a psql shell inside the Postgres container
	$(COMPOSE) exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

check: ## Repo sanity checks (run by CI)
	@for f in $(REQUIRED_DOCS); do test -s $$f || { echo "missing or empty: $$f"; exit 1; }; done
	@echo "docs: ok"
	@if command -v docker >/dev/null 2>&1; then $(COMPOSE) config -q && echo "compose: ok"; \
	 else echo "compose: skipped (docker not installed)"; fi

test: test-ingest test-agent ## Run all test suites

test-ingest: ## Python tests (database tests need TEST_DATABASE_URL=...<db>_test)
	cd ingest && uv run pytest -q

# $(1) = build directory name, $(2) = extra CMake flags
define agent_tests
	cmake -S agent -B agent/build/$(1) -DCMAKE_BUILD_TYPE=Debug $(2)
	cmake --build agent/build/$(1) --parallel
	ctest --test-dir agent/build/$(1) --output-on-failure
endef

ASAN_FLAGS := -DEVENTFLOW_SANITIZE=address,undefined
TSAN_FLAGS := -DEVENTFLOW_SANITIZE=thread

test-agent: ## Build the C++ agent and run its tests
	$(call agent_tests,debug,)

test-agent-asan: ## Same, under AddressSanitizer + UndefinedBehaviorSanitizer
	$(call agent_tests,asan,$(ASAN_FLAGS))

test-agent-tsan: ## Same, under ThreadSanitizer (finds data races)
	$(call agent_tests,tsan,$(TSAN_FLAGS))

TEST_DB_URL := postgresql://eventflow:eventflow-dev@localhost:$${POSTGRES_PORT:-5432}/eventflow_test

test-db: up ## Python tests including database tests, against the compose Postgres
	@$(COMPOSE) exec -T postgres sh -c 'psql -U "$$POSTGRES_USER" -d postgres -tAc \
		"SELECT 1 FROM pg_database WHERE datname = '"'"'eventflow_test'"'"'" | grep -q 1 \
		|| createdb -U "$$POSTGRES_USER" eventflow_test'
	cd ingest && TEST_DATABASE_URL=$(TEST_DB_URL) uv run pytest -q

lint: ## Lint and format-check the Python code
	cd ingest && uv run ruff check . && uv run ruff format --check .
