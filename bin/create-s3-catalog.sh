#!/usr/bin/env bash
set -euo pipefail

PROJECT_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
ENV_FILE="${PROJECT_ROOT}/.env"

if [[ -f "$ENV_FILE" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$ENV_FILE"
  set +a
fi

for variable in AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_REGION AWS_ENDPOINT_URL_S3 ICEBERG_CATALOG_BUCKET; do
  if [[ -z "${!variable:-}" ]]; then
    echo "Error: ${variable} must be set in ${ENV_FILE}." >&2
    exit 1
  fi
done

if ! command -v aws >/dev/null 2>&1; then
  echo "Error: AWS CLI is required. Install AWS CLI v2 and try again." >&2
  exit 1
fi

export AWS_EC2_METADATA_DISABLED=true

BUCKET="$ICEBERG_CATALOG_BUCKET"
ENDPOINT="$AWS_ENDPOINT_URL_S3"
REGION="$AWS_REGION"

aws --endpoint-url "$ENDPOINT" --region "$REGION" s3api head-bucket --bucket "$BUCKET" >/dev/null 2>&1 && {
  echo "Lakehouse bucket already exists: s3://${BUCKET}/"
  exit 0
}

aws --endpoint-url "$ENDPOINT" --region "$REGION" s3api create-bucket --bucket "$BUCKET"
echo "Created lakehouse bucket: s3://${BUCKET}/"
