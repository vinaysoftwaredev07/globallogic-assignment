.PHONY: up down logs test lint format

COMPOSE := docker compose
TEST_COMPOSE := docker compose -p cp-test -f docker-compose.test.yml
CONTROL_PLANE_PORT ?= 8000
export CONTROL_PLANE_PORT

up:
	$(COMPOSE) up --build -d
	@echo "Waiting for control-plane readiness on port $(CONTROL_PLANE_PORT)..."
	@for i in $$(seq 1 40); do \
		if curl -fsS http://localhost:$(CONTROL_PLANE_PORT)/readyz >/dev/null 2>&1; then \
			echo "Control plane is ready at http://localhost:$(CONTROL_PLANE_PORT)"; \
			exit 0; \
		fi; \
		sleep 1; \
	done; \
	echo "Control plane failed to become ready in time"; \
	$(COMPOSE) logs control-plane; \
	exit 1

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f

test:
	@status=0; \
	$(TEST_COMPOSE) up --build --abort-on-container-exit --exit-code-from test-runner || status=$$?; \
	$(TEST_COMPOSE) down -v --remove-orphans; \
	exit $$status

lint:
	uv run ruff check src tests
	uv run ruff format --check src tests
	uv run mypy src
	uv run bandit -r src -c pyproject.toml

format:
	uv run ruff format src tests
	uv run ruff check --fix src tests
