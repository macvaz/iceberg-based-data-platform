#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
COMPOSE_FILE="${PROJECT_ROOT}/docker/compose.yaml"
ENV_FILE="${PROJECT_ROOT}/.env"

BUILD_ARG=()
for arg in "$@"; do
  if [[ "$arg" == "--build" ]]; then
    BUILD_ARG=(--build)
    break
  fi
done

docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" up -d "${BUILD_ARG[@]}" --remove-orphans
