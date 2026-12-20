# syntax=docker/dockerfile:1
# Multi-stage: uv resolves the locked deps in a builder, the runtime gets only the venv + code.
# Both stages are multi-arch (linux/arm64 for the laptop, linux/amd64 for CI).
FROM ghcr.io/astral-sh/uv:0.14.0 AS uv

FROM python:3.12.16-slim-trixie AS builder
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
# Dependencies first: this layer is cached until uv.lock changes.
COPY pyproject.toml uv.lock README.md ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-default-groups --no-install-project
COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv uv sync --locked --no-default-groups --no-editable

FROM python:3.12.16-slim-trixie
RUN useradd --create-home --uid 10001 app
WORKDIR /app
COPY --from=builder /app/.venv /app/.venv
COPY schemas ./schemas
COPY tests/fixtures/ws_sample.jsonl ./replay/ws_sample.jsonl
RUN mkdir -p /data/gaps && chown -R app /data
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1 \
    REPLAY_FILE=/app/replay/ws_sample.jsonl GAPS_FILE=/data/gaps/gaps.jsonl
USER app
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=3 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"
CMD ["python", "-m", "csl.producer.main"]
