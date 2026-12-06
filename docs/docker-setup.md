# Docker and S3 setup

Start the local environment and provision the catalog bucket:

```bash
docker compose -f docker/compose.yaml --env-file .env up -d --build
./bin/create-s3-catalog.sh
```

The Compose project starts SeaweedFS and the Lance API, but it does not create S3 buckets. Use the host-side script to create or verify the catalog bucket.

## Host prerequisites

The project expects these tools outside Docker:

- Docker Engine and the Docker Compose plugin
- `uv` for Python commands
- AWS CLI v2 for inspecting and transferring objects in SeaweedFS

Install AWS CLI v2 using the official Linux installer:

```bash
curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o /tmp/awscliv2.zip
unzip -q /tmp/awscliv2.zip -d /tmp
sudo /tmp/aws/install
aws --version
```

Using the official AWS CLI v2 binary is recommended rather than installing the older AWS CLI v1 through `pip`. The AWS CLI credentials and endpoint must be loaded explicitly for host commands:

```bash
set -a
source .env
set +a
aws s3 ls
```

## Environment variables

The API and S3 credentials are supplied through the top-level `.env` file:

```env
LANCE_API_PREWARM=0
AWS_ACCESS_KEY_ID=<admin-access-key>
AWS_SECRET_ACCESS_KEY=<admin-secret-key>
AWS_REGION=us-east-1
AWS_ENDPOINT_URL_S3=http://127.0.0.1:8333
LANCE_CATALOG_BUCKET=lakehouse
SEAWEEDFS_S3_READONLY_ACCESS_KEY=<read-only-access-key>
SEAWEEDFS_S3_READONLY_SECRET_KEY=<read-only-secret-key>
```

| Variable | Required | Description |
|---|---:|---|
| `LANCE_API_PREWARM` | No | Set to `1`, `true`, or `yes` to preload active Lance indexes for registered tables supported by this application during API startup. |
| `AWS_ACCESS_KEY_ID` | Yes | Admin access key used by S3-compatible clients. |
| `AWS_SECRET_ACCESS_KEY` | Yes | Admin secret key used by S3-compatible clients. |
| `AWS_REGION` | No | AWS region name exposed to S3-compatible clients. |
| `AWS_ENDPOINT_URL_S3` | No | S3-compatible endpoint used by host tools. |
| `LANCE_CATALOG_BUCKET` | Yes | Catalog bucket name used exclusively by `bin/create-s3-catalog.sh`. |
| `SEAWEEDFS_S3_READONLY_ACCESS_KEY` | Yes | Access key for the read-only SeaweedFS S3 identity. |
| `SEAWEEDFS_S3_READONLY_SECRET_KEY` | Yes | Secret key for the read-only SeaweedFS S3 identity. |

Without prewarming, indexes are loaded lazily when first queried. Startup warm-up status is available from `/health`.

## S3 object store server

SeaweedFS provides the S3-compatible object-store endpoint:

- S3 endpoint: `http://127.0.0.1:8333`
- Master: `http://127.0.0.1:9333`
- Filer: `http://127.0.0.1:8888`
- Storage volume: `seaweedfs-data`

Containers access SeaweedFS through `http://seaweedfs:8333`. Registered Lance tables are resolved through the configured Lance Directory Catalog and backed by data in SeaweedFS. A Lance dataset is not exposed by the API as a table unless it is registered and has a `TableDefinition` supported by this application.

## Bucket and identities

Create or verify the catalog bucket from the host without starting an AWS CLI container:

```bash
./bin/create-s3-catalog.sh
```

The script reads the bucket name from `LANCE_CATALOG_BUCKET` and fails if required S3 settings are missing; it does not contain a bucket-name fallback. It also reads the endpoint and region from `.env`. SeaweedFS configures these static S3 identities:

- `admin`: the `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` credentials, with full administrative access.
- `lance-readonly`: read and list access only for the `LANCE_CATALOG_BUCKET` bucket.

A static identity is the simplest SeaweedFS equivalent of a service account. In AWS terminology, it is a user/credential plus permissions; it is not an STS-assumable IAM role. Full IAM roles require SeaweedFS's IAM/STS configuration and an identity provider.

The read-only credentials are configured in `.env` using `SEAWEEDFS_S3_READONLY_ACCESS_KEY` and `SEAWEEDFS_S3_READONLY_SECRET_KEY`. Use unique values outside local development. The static identity configuration is in `docker/s3.json`.

## Upload the Parquet dataset

Load the project S3 settings and upload `datasets/aggregated_risk.parquet` to the configured SeaweedFS bucket:

```bash
set -a
source .env
set +a

aws s3 cp datasets/aggregated_risk.parquet \
  "s3://${LANCE_CATALOG_BUCKET}/staging/parquet/aggregated_risk.parquet" \
  --endpoint-url "$AWS_ENDPOINT_URL_S3"

aws s3 ls "s3://${LANCE_CATALOG_BUCKET}/staging/parquet/" \
  --endpoint-url "$AWS_ENDPOINT_URL_S3"
```

This writes the object to:

```text
s3://lakehouse/staging/parquet/aggregated_risk.parquet
```

The Parquet upload is optional; the primary aggregated-risk workflow writes Lance data directly through `generate_lance_data`.

## Query API

The API operates on registered tables that have a supported `TableDefinition`. Datasets that are not catalog-registered or have no supported definition are not exposed through table operations. The catalog endpoints list application-supported definitions:

- `GET /health`
- `GET /catalog`
- `GET /catalog/definition?table_name=...` (defaults to `aggregated_risk`)
- `GET /tables/query?table_name=aggregated_risk&indexes=month&values=202603&fields=month,holder_id,date_time&limit=100`

The API is available at `http://127.0.0.1:8000`. Open the interactive documentation at `http://127.0.0.1:8000/docs`.

Start the API without Docker:

```bash
uv sync
uv run api
```

Query the registered `aggregated_risk` table with:

```bash
curl -G 'http://127.0.0.1:8000/tables/query' \
  --data-urlencode 'table_name=aggregated_risk' \
  --data-urlencode 'indexes=month' \
  --data-urlencode 'values=202603' \
  --data-urlencode 'fields=month,holder_id,date_time,product_type,drawn_total_keur' \
  --data-urlencode 'limit=100'
```

Pass `table_name` as a query parameter to target another supported table; it
defaults to `aggregated_risk`.

The query parameters are:

- `indexes`: comma-separated condition columns
- `values`: comma-separated values in the same order as `indexes`
- `fields`: comma-separated returned columns, or `*` for every column
- `limit`: maximum number of rows to return

By default, the response includes every column and up to 1,000 rows.

For the complete executable workflow, see [`notebooks/table_operations.ipynb`](../notebooks/table_operations.ipynb).
