.PHONY: up down logs test lint format quality-checksum sonar-up sonar sonar-down

COMPOSE := docker compose
TEST_COMPOSE := docker compose -p cp-test -f docker-compose.test.yml
SONAR_COMPOSE := docker compose -p cp-sonar -f docker-compose.sonar.yml
CONTROL_PLANE_PORT ?= 8000
SONARQUBE_PORT ?= 9000
export CONTROL_PLANE_PORT
export SONARQUBE_PORT

define ensure_env
	@python3 -c 'import pathlib, secrets; p = pathlib.Path(".env"); existing = p.read_text(encoding="utf-8") if p.exists() else ""; lines = [ln for ln in existing.splitlines() if ln.strip()]; present = {ln.split("=", 1)[0].strip() for ln in lines if "=" in ln}; defaults = [("POSTGRES_USER", "cp_user"), ("POSTGRES_PASSWORD", secrets.token_hex(16)), ("POSTGRES_DB", "controlplane"), ("RABBITMQ_USER", "cp_mq"), ("RABBITMQ_PASS", secrets.token_hex(16)), ("API_ACCESS_TOKEN", secrets.token_urlsafe(32)), ("API_READONLY_TOKEN", secrets.token_urlsafe(32)), ("API_CLIENT_SECRET", secrets.token_urlsafe(32)), ("SONAR_ADMIN_PASSWORD", f"Cp!{secrets.token_hex(12)}A9")]; added = [f"{k}={v}" for k, v in defaults if k not in present]; (p.write_text("\n".join(lines + added) + "\n", encoding="utf-8"), p.chmod(0o600), print("Updated local .env with random credentials (chmod 600)")) if added else None'
endef

up:
	$(call ensure_env)
	@set -a && . ./.env && set +a && $(COMPOSE) up --build -d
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
	@if [ -f .env ]; then set -a && . ./.env && set +a; fi; \
	$(COMPOSE) down -v

logs:
	@if [ -f .env ]; then set -a && . ./.env && set +a; fi; \
	$(COMPOSE) logs -f

test:
	@mkdir -p reports
	@status=0; \
	export TEST_POSTGRES_USER="cp_test"; \
	export TEST_POSTGRES_PASSWORD="$$(python3 -c 'import secrets; print(secrets.token_hex(16))')"; \
	export TEST_POSTGRES_DB="controlplane_test"; \
	export TEST_RABBITMQ_USER="cp_mq_test"; \
	export TEST_RABBITMQ_PASS="$$(python3 -c 'import secrets; print(secrets.token_hex(16))')"; \
	export TEST_API_ACCESS_TOKEN="$$(python3 -c 'import secrets; print(secrets.token_urlsafe(24))')"; \
	export TEST_API_READONLY_TOKEN="$$(python3 -c 'import secrets; print(secrets.token_urlsafe(24))')"; \
	export TEST_API_CLIENT_SECRET="$$(python3 -c 'import secrets; print(secrets.token_urlsafe(24))')"; \
	$(TEST_COMPOSE) down -v --remove-orphans >/dev/null 2>&1 || true; \
	$(TEST_COMPOSE) up --build --abort-on-container-exit --exit-code-from test-runner || status=$$?; \
	$(TEST_COMPOSE) down -v --remove-orphans; \
	exit $$status

lint:
	uv run ruff check src tests scripts
	uv run ruff format --check src tests scripts
	uv run mypy src
	uv run bandit -r src -c pyproject.toml

format:
	uv run ruff format src tests scripts
	uv run ruff check --fix src tests scripts

quality-checksum:
	mkdir -p reports
	uv run ruff check --output-format=json src tests scripts > reports/ruff.json
	uv run bandit -r src -c pyproject.toml -f json -o reports/bandit.json
	uv run python scripts/quality_gate_checksum.py

sonar-up:
	$(call ensure_env)
	@set -a && . ./.env && set +a && $(SONAR_COMPOSE) up -d sonarqube

sonar: test sonar-up
	@set -a && . ./.env && set +a && python3 scripts/run_sonar_scan.py

sonar-down:
	$(SONAR_COMPOSE) down -v
