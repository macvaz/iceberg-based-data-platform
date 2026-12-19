FROM python:3.12-slim-bookworm AS builder

WORKDIR /app

RUN pip install --no-cache-dir uv

COPY pyproject.toml uv.lock README.md ./
COPY packages ./packages

RUN uv sync --package api --no-dev

FROM python:3.12-slim-bookworm

WORKDIR /app

COPY --from=builder /app /app

EXPOSE 8000

CMD ["/app/.venv/bin/api"]
