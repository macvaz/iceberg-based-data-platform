#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
COMPOSE_FILE="${PROJECT_ROOT}/docker/compose.yaml"
ENV_FILE="${PROJECT_ROOT}/.env"

docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" up -d --no-build --no-deps query-api
docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" restart query-api
