FROM python:3.12-slim-bookworm

WORKDIR /app

RUN pip install --no-cache-dir uv

COPY pyproject.toml uv.lock README.md ./
COPY packages ./packages

RUN uv sync --all-packages --no-dev

EXPOSE 8000

CMD ["uv", "run", "--no-sync", "api"]
