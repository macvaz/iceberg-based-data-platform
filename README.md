# Lakehouse architecture with random access

A benchmarking project for evaluating random-access and filtered query performance across table formats, query engines, and object storage.

## Index

1. [Description](#1-description)
2. [Technologies](#2-technologies)
3. [Data architecture](docs/data-architecture.md)
4. [Lance tools](docs/lance-tools.md)
5. [Query performance](docs/query-performance.md)
6. [Docker and S3 setup](docs/docker-setup.md)
7. [Command quick reference](#7-command-quick-reference)

## 1. Description

This repository focuses on the `aggregated_risk` dataset stored in Lance, with Apache Parquet as an optional comparison format. It covers schema-driven data generation, catalog registration, scalar-index lookups, projection pushdown, and querying with DuckDB, Polars, and the Lance API.

The target architecture uses a **table catalog** as the metadata and table-management layer and **SeaweedFS** as the S3-compatible object-storage provider. SeaweedFS stores table data and related catalog artifacts while client tools address datasets through the catalog and S3 APIs.

### 1.1 Source code layout

The source code and configuration are organized as follows:

```text
.
├── README.md
├── pyproject.toml
├── uv.lock
├── docker/
│   ├── query-api
│   │      └── Dockerfile
│   └── compose.yaml
├── src/
│   ├── api/
│   │   ├── api.py
│   │   ├── models/
│   │   └── queries/
│   ├── commons/
│   │   ├── constants.py
│   │   ├── datamodel/
│   │   │   └── aggregated_risk/
│   │   │       └── table.py
│   │   └── lance/
│   │       └── table_metadata.py
├── notebooks/
└── .venv/
```

## 2. Technologies

| Technology | Purpose |
|---|---|
| Python 3.12 | Application and benchmark runtime |
| Lance / pylance | Columnar Lance dataset storage, BTREE indexes, native filtering, and scanning |
| Apache Parquet | Baseline columnar file format and full-scan comparison |
| PyArrow | Arrow tables and interoperability |
| Polars | DataFrame query and Lance/Parquet comparison |
| DuckDB | SQL and parallel scan benchmark engine |
| FastAPI / Uvicorn | HTTP API for datasets and indexed lookups |
| Lance catalog | Planned metadata, namespace, table, and snapshot discovery layer |
| SeaweedFS | S3-compatible object-storage provider |
| Docker Compose | Local API and SeaweedFS environment |
| `uv` | Python dependency and command management |

## 3. Data architecture

See [Data architecture](docs/data-architecture.md) for the catalog and object-store layout, data-access flow, and the roles of Lance and Parquet.

## 4. Lance tools

See [Lance tools](docs/lance-tools.md) for dataset conversion, index management, registering tables, generating synthetic data, and partition-read examples.

## 5. Query performance

See [Query performance](docs/query-performance.md) for native Lance, Polars, and DuckDB query usage, supported options, and benchmark results.

## 6. Docker and S3 setup

See [Docker and S3 setup](docs/docker-setup.md) for starting local services, configuring environment variables, provisioning the bucket, and using the query API.

## 7. Command quick reference

Run commands from the repository root. Configure `.env` before using the object store or Lance catalog commands; see [Docker and S3 setup](docs/docker-setup.md).

### Environment and services

| Command | Purpose |
|---|---|
| `uv sync` | Install the project and its dependencies. |
| `./bin/start-docker-compose.sh` | Start the local SeaweedFS and API services. |
| `./bin/stop-docker-compose.sh` | Stop the local services. |
| `./bin/create-s3-catalog.sh` | Create or verify the configured S3 bucket. |
| `uv run api` | Run the query API locally. |

### Lance data and indexes

| Command | Purpose |
|---|---|
| `uv run convert_from_parquet [SOURCE]` | Convert a Parquet dataset to a local Lance dataset. |
| `uv run create_indexes [DATASET] [--columns ...]` | Create Lance indexes. |
| `uv run drop_indexes [DATASET] [--indices ...]` | Remove Lance indexes. |
| `uv run register_lance_table [--namespace curated] [--dataset aggregated_risk]` | Register a table in the Lance catalog. |
| `uv run delete_lance_table TABLE [--namespace curated]` | Delete a table from the Lance catalog. |
| `uv run generate_lance_data TABLE --month YYYYMM [--rows N] [--seed N] [--mode MODE]` | Generate a monthly partition and append it to the registered S3-backed table. Modes: `create`, `append`, or `overwrite`. |
| `uv run partition_read_examples --month YYYYMM [--holder-id ID] [--engine ENGINE]` | Read one month partition with `native`, `polars`, `duckdb`, or `all`. |

### Queries

| Command | Purpose |
|---|---|
| `uv run query_native [OPTIONS]` | Query Lance with the native scanner. |
| `uv run query_polars [OPTIONS]` | Query Lance or Parquet using Polars. |
| `uv run query_duckdb [OPTIONS]` | Query Lance or Parquet using DuckDB. |

For object-store setup, Parquet uploads, query options, and complete examples, use the detailed guides above.

### Local S3 deployment

Start the local SeaweedFS and API containers, load host credentials and endpoint settings, and provision the catalog bucket:

```bash
set -a
source .env
set +a

docker compose -f docker/compose.yaml --env-file .env up -d
./bin/create-s3-catalog.sh
```

Inspect buckets and objects, upload a Parquet file, or stop the local deployment:

```bash
aws s3 ls --endpoint-url "$AWS_ENDPOINT_URL_S3"

aws s3 cp datasets/aggregated_risk.parquet \
  "s3://${LANCE_CATALOG_BUCKET}/staging/parquet/aggregated_risk.parquet" \
  --endpoint-url "$AWS_ENDPOINT_URL_S3"

aws s3 ls "s3://${LANCE_CATALOG_BUCKET}/staging/parquet/" \
  --endpoint-url "$AWS_ENDPOINT_URL_S3"

curl -X DELETE "http://localhost:8888/buckets/lakehouse/catalog/curated/aggregated_risk/?recursive=true"

./bin/stop-docker-compose.sh
```

The example writes `s3://lakehouse/staging/parquet/aggregated_risk.parquet`.
