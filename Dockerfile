# syntax=docker/dockerfile:1

FROM python:3.15-slim AS base

COPY --from=ghcr.io/astral-sh/uv:0.12.7 /uv /uvx /bin/

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PATH="/app/.venv/bin:$PATH"

COPY pyproject.toml uv.lock README.md ./

FROM base AS runtime

RUN groupadd --system appuser \
    && useradd --system --gid appuser --home-dir /app --shell /sbin/nologin appuser \
    && uv sync --frozen --no-install-project --no-dev

COPY alembic.ini ./
COPY alembic ./alembic
COPY src ./src

RUN uv sync --frozen --no-dev && chown -R appuser:appuser /app

USER appuser

EXPOSE 8000

CMD ["uvicorn", "control_plane.main:get_asgi_app", "--factory", "--host", "0.0.0.0", "--port", "8000", "--no-server-header"]

FROM base AS test

RUN uv sync --frozen --no-install-project

COPY alembic.ini sonar-project.properties ./
COPY alembic ./alembic
COPY src ./src
COPY scripts ./scripts
COPY tests ./tests

RUN uv sync --frozen
