# Lakehouse architecture with random access

A benchmarking project for evaluating random-access and filtered query performance across table formats, query engines, and object storage.

## Index

1. [Description](#1-description)
2. [Technologies](#2-technologies)
3. [Data architecture](#3-data-architecture)
4. [Lance tools](#4-lance-tools)
5. [Query performance analysis](#5-query-performance-analysis)
6. [Docker setup](#6-docker-setup)

## 1. Description

This repository compares the same `hits` dataset stored in Apache Parquet and Lance. It benchmarks full scans, scalar-index lookups, projection pushdown, and native Lance filtering with DuckDB, Polars, and the Lance API.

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
│   │   │   └── aggregated_risk.py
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

### 3.1. Data access

Lance datasets use `UserID`, `EventDate`, `ClientIP`, and `RegionID` BTREE indexes. Parquet remains useful as a portable analytical baseline. The table catalog can expose both formats as catalog-managed tables rather than requiring applications to know local filesystem paths.

```text
      Query API 
          |
          v
     Table catalog
   (Lance Directory)
          |
          v
        SeaweedFS 
     (Object store)
          |
          v
   Lance or Parquet data
```

The table catalog is intended to resolve table names, storage locations, schemas, and versions. SeaweedFS supplies the S3-compatible object store and stores the physical Lance or Parquet objects. This separation allows benchmark workloads to use catalog-managed table locations without embedding environment-specific paths in query code.

### 3.2. Bucket layout

SeaweedFS uses the `LANCE_CATALOG_BUCKET` setting from `.env` as the single governed lakehouse bucket. In the current environment, that bucket is `lakehouse`:

```text
s3://lakehouse/
├── catalog/                 # Lance Directory Catalog root
│   ├── __manifest/          # V2 namespace and table manifest table
│   ├── curated/             # Curated-domain namespace
│   │   └── hits.lance/
│   │       ├── data/
│   │       ├── _versions/
│   │       ├── _transactions/
│   │       └── _indices/
├── staging/                 
│   └── parquet/             # Parquet datasets
|       └── hits.parquet     # Hits dataset in parquet format
```

The Lance catalog is rooted at `s3://lakehouse/catalog/`. Each table directory contains its own Lance data, manifests, transactions, and indexes. Raw source files remain under `lakehouse/landing/` until validation and conversion, while governed Lance tables live under `lakehouse/catalog/<namespace>/`.

Lifecycle policies should apply only to `landing/` and `archive/`. Do not expire Lance `_versions/` or `_transactions/` objects for active tables, because those objects participate in snapshots and ACID commits.

### 3.3. Table formats


| Format | Role in this project | Main access pattern |
|---|---|---|
| Lance | Indexed primary benchmark format | Native Lance scanner, BTREE scalar indexes, and projection pushdown |
| Apache Parquet | Scan and compatibility baseline | Parallel column scans with DuckDB or Polars |


## 4. Lance tools

The shared dataset configuration is in `src/commons/constants.py`:

- `DATASET_NAME` selects the default dataset name (`hits`).
- `INDEX_COLUMNS` lists the configured BTREE index columns (`UserID`, `EventDate`, `ClientIP`, `RegionID`).
- `get_parquet_dataset_path(name)` returns `datasets/<name>.parquet`.
- `get_lance_dataset_path(name)` returns `datasets/<name>.lance`.

## 4.1 Convert Parquet to Lance

```bash
uv run convert_from_parquet
```

`convert_from_parquet` accepts one optional positional source path. By default, it
uses `datasets/hits.parquet` and creates `datasets/hits.lance`:

```bash
uv run convert_from_parquet datasets/hits.parquet
```

The conversion reports batch progress and writes the Lance dataset with 2,000,000
maximum rows per data file and 32,768 maximum rows per row group.

## 4.2 Create Lance indexes

```bash
uv run create_indexes
```

`create_indexes` accepts an optional Lance dataset path and `--columns`:

```bash
uv run create_indexes datasets/hits.lance --columns WatchID EventTime
```

- Positional `dataset` defaults to `datasets/hits.lance`.
- `--columns` accepts one or more column names separated by spaces.
- Omitting `--columns` creates BTREE indexes for `UserID`, `EventDate`, `ClientIP`,
  and `RegionID`.

## 4.3 Remove Lance indexes

```bash
uv run drop_indexes
```

`drop_indexes` accepts an optional Lance dataset path and `--indices`:

```bash
uv run drop_indexes datasets/hits.lance --indices UserID EventDate
uv run drop_indexes datasets/hits.lance --indices UserID_idx EventDate_idx
```

- Positional `dataset` defaults to `datasets/hits.lance`.
- `--indices` accepts index names or indexed column names.
- Omitting `--indices` removes every active index.
- After removal, the tool deletes orphaned UUID directories under `_indices` that
  are no longer referenced by the Lance dataset.

## 4.4 Create a Lance dataset in the object store

A reusable table definition belongs in `src/commons/datamodel/`. Its PyArrow schema
and partition metadata are used by the Lance catalog and write helpers.

For example, `aggregated_risk` is defined in
`src/commons/datamodel/aggregated_risk.py`:

```bash
uv run register_lance_table --namespace curated --dataset aggregated_risk
```

The registration command creates the namespace when needed, applies the partition
properties from the datamodel, and registers `aggregated_risk`.

## 4.5 Partition-read experiments (ETL)

The `src/etl/` examples explore partition access independently from the HTTP API.
They resolve the identity partition from table metadata and open only
`s3://.../curated/aggregated_risk/month=<value>.lance`.

Run one engine or compare all engines:

```bash
uv run partition_read_examples --month 202601 --engine native
uv run partition_read_examples --month 202601 --engine polars
uv run partition_read_examples --month 202601 --engine duckdb
uv run partition_read_examples --month 202601 --client-id 42 --engine all
```

The examples show three access patterns:

- **Lance native:** `lance.dataset(location).scanner(filter=...)`
- **Polars:** `lance.dataset(location)` -> `pl.scan_lance(dataset)` -> lazy filters
- **DuckDB:** Lance opens the selected partition, the result becomes an Arrow table,
  and DuckDB registers that table before executing SQL

The DuckDB example is intentionally Arrow-interoperability, not a claim that
DuckDB automatically discovers Lance partition directories. Partition discovery
and location selection belong to the catalog/ETL code.

## 5. Query performance analysis

All query commands share the same index, value, field, and value-format behavior.
Each `--indexes` item is paired with the corresponding `--values` item by position,
and conditions are combined with `AND`.

Input formats:

- `UserID`: unsigned 64-bit integer
- `WatchID` and `RefererHash`/`URLHash`: unsigned 64-bit integer
- `EventDate`: `YYYY-MM-DD`
- `ClientIP`: dotted IPv4 address
- Other columns: integer, floating-point, Boolean, or string inferred from the value

The human-readable inputs are converted to the signed or encoded representations
stored in Lance and Parquet. For example, `15985305027620249815` becomes
`-2461439046089301801` for an Int64 `UserID` column.

## 5.1 Polars query

```bash
uv run query_polars \
  --indexes UserID,EventDate \
  --values "15985305027620249815,2013-07-15" \
  --fields WatchID,EventDate
```

The Polars command supports:

- `--lance [DATASET]` to query a Lance dataset; defaults to `hits`.
- `--parquet [DATASET]` to query a Parquet dataset; defaults to `hits`.
- `--indexes INDEXES` for comma-separated condition columns.
- `--values VALUES` for comma-separated values in the same order as `--indexes`.
- `--fields FIELDS` for comma-separated returned columns, or `*` for every column.

By default, it queries Lance using `hits` and `UserID = -2461439046089301801`:

```bash
uv run query_polars
```

Choose one dataset explicitly:

```bash
uv run query_polars --lance hits
uv run query_polars --parquet hits
```

If both `--lance` and `--parquet` are specified, Polars queries and compares both
result sets and reports if their rows differ.

## 5.2 DuckDB query

```bash
uv run query_duckdb \
  --indexes UserID,EventDate \
  --values "15985305027620249815,2013-07-15" \
  --fields WatchID,EventDate
```

The DuckDB command uses the same arguments and dataset selection behavior as
`query_polars`. For Lance, it uses native Lance filtering and DuckDB result
ordering; for Parquet, it reads the dataset directly with DuckDB.

```bash
uv run query_duckdb --lance hits
uv run query_duckdb --parquet hits
uv run query_duckdb \
  --indexes UserID,EventDate \
  --values "15985305027620249815,2013-07-15" \
  --fields WatchID,UserID,EventDate
```

## 5.3 Native Lance query

```bash
uv run query_native \
  --indexes UserID,EventDate \
  --values "15985305027620249815,2013-07-15" \
  --fields WatchID,EventDate
```

`query_native` accepts `--lance [DATASET]`, `--indexes`, `--values`, and `--fields`,
but it does not support querying Parquet or comparing two engines. It uses Lance
scanners directly with Lance scalar-index filtering and native result ordering,
without importing Polars or DuckDB.

```bash
uv run query_native --lance hits
uv run query_native --indexes UserID --values "15985305027620249815"
```

## 5.4 Query response configuration

Every query implementation reports:

- The selected dataset path
- Execution time
- Output row count
- Output column count
- Estimated in-memory result size

For Lance queries, the response also includes the generated Lance filter and
`LanceRead`/`ScalarIndexQuery` plan metrics. Use `--fields` to control the projected
result columns; it accepts a comma-separated field list and defaults to `*`, which
returns every column.

## 5.5 Disk layout

The current Lance dataset occupies approximately **24 GB**. Data files occupy
approximately **23 GB**, while active index directories occupy approximately
**1.07 GB**.

| Component | Approximate size | Share of dataset |
|---|---:|---:|
| Total Lance dataset | 24 GB | 100% |
| Data files | 23 GB | ~96% |
| Active indexes | 1.07 GB | ~4% |

Active BTREE indexes:

| Index | Column | Approximate size |
|---|---|---:|
| `UserID_idx` | `UserID` | 651 MB |
| `EventDate_idx` | `EventDate` | 443 MB |

Only active index UUID directories remain under `_indices` after orphan cleanup.

## 5.6 Lookup performance

| Path | Mechanism | Time |
|---|---|---:|
| DuckDB on Parquet | Parallel scan of the full `WatchID` column (~800 MB) plus one row group | ~1.3 s |
| Polars on Parquet | Same scan with additional processing | ~16 s |
| Polars on Lance | BTREE index lookup | ~0.2 s |
| Native Lance | BTREE index lookup | ~0.03 s |
| DuckDB on Lance (Arrow scan) | BTREE index lookup with filter pushdown | ~0.03 s |

## 5.7 Projection impact

Projecting 4 columns instead of 105 substantially reduced data fetch and processing:

| Metric | 105 columns | 4 columns | Change |
|---|---:|---:|---:|
| Bytes read | 118.2 KB | 42.2 KB | ~2.8× less |
| IOPS | 92 | 7 | ~13× fewer |
| Compute elapsed | 1.49 ms | 0.68 ms | ~2.2× faster |
| Total elapsed | 2.49 ms | 1.23 ms | ~2× faster |

## 6. Docker setup

Start the local environment and provision the catalog bucket:

```bash
docker compose -f docker/compose.yaml --env-file .env up -d
./bin/create-s3-catalog.sh
```

The Compose project starts SeaweedFS and the Lance API, but it does not create S3 buckets. Use the host-side script to create or verify the catalog bucket.

### Host prerequisites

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

## 6.1 Environment variables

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
| `LANCE_API_PREWARM` | No | Set to `1`, `true`, or `yes` to preload every active Lance index for every discovered dataset during API startup. |
| `AWS_ACCESS_KEY_ID` | Yes | Admin access key used by S3-compatible clients. |
| `AWS_SECRET_ACCESS_KEY` | Yes | Admin secret key used by S3-compatible clients. |
| `AWS_REGION` | No | AWS region name exposed to S3-compatible clients. |
| `AWS_ENDPOINT_URL_S3` | No | S3-compatible endpoint used by host tools. |
| `LANCE_CATALOG_BUCKET` | Yes | Catalog bucket name used exclusively by `bin/create-s3-catalog.sh`. |
| `SEAWEEDFS_S3_READONLY_ACCESS_KEY` | Yes | Access key for the read-only SeaweedFS S3 identity. |
| `SEAWEEDFS_S3_READONLY_SECRET_KEY` | Yes | Secret key for the read-only SeaweedFS S3 identity. |

Without prewarming, indexes are loaded lazily when first queried. Startup warm-up status is available from `/health`.

## 6.2 S3 object store server

SeaweedFS provides the S3-compatible object-store endpoint:

- S3 endpoint: `http://127.0.0.1:8333`
- Master: `http://127.0.0.1:9333`
- Filer: `http://127.0.0.1:8888`
- Storage volume: `seaweedfs-data`

Containers access SeaweedFS through `http://seaweedfs:8333`. Lance datasets are discovered through the configured Lance Directory Catalog and read from SeaweedFS.

### Bucket and identities

Create or verify the catalog bucket from the host without starting an AWS CLI container:

```bash
./bin/create-s3-catalog.sh
```

The script reads the bucket name from `LANCE_CATALOG_BUCKET` and fails if required S3 settings are missing; it does not contain a bucket-name fallback. It also reads the endpoint and region from `.env`. SeaweedFS configures these static S3 identities:

- `admin`: the `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` credentials, with full administrative access.
- `lance-readonly`: read and list access only for the `LANCE_CATALOG_BUCKET` bucket.

A static identity is the simplest SeaweedFS equivalent of a service account. In AWS terminology, it is a user/credential plus permissions; it is not an STS-assumable IAM role. Full IAM roles require SeaweedFS's IAM/STS configuration and an identity provider.

The read-only credentials are configured in `.env` using `SEAWEEDFS_S3_READONLY_ACCESS_KEY` and `SEAWEEDFS_S3_READONLY_SECRET_KEY`. Use unique values outside local development. The static identity configuration is in `docker/s3.json`.

### Upload the Parquet dataset

Load the project S3 settings and upload `datasets/hits.parquet` to the configured SeaweedFS bucket:

```bash
set -a
source .env
set +a

aws s3 cp datasets/hits.parquet \
  "s3://${LANCE_CATALOG_BUCKET}/staging/parquet/hits.parquet" \
  --endpoint-url "$AWS_ENDPOINT_URL_S3"

aws s3 ls "s3://${LANCE_CATALOG_BUCKET}/staging/parquet/" \
  --endpoint-url "$AWS_ENDPOINT_URL_S3"
```

This writes the object to:

```text
s3://lakehouse/staging/parquet/hits.parquet
```

The destination key should change if the dataset name or benchmark layout changes. Replace `hits.parquet` in both the source and destination when uploading another dataset.

## 6.3 Query API

The Lance API exposes dataset discovery, Arrow schemas, and indexed lookups:

- `GET /health`
- `GET /datasets`
- `GET /datasets/{name}/schema`
- `GET /datasets/{name}/query?indexes=UserID&values=15985305027620249815&fields=WatchID,EventDate&limit=100`

The API is available at `http://127.0.0.1:8000`. Open the interactive documentation at `http://127.0.0.1:8000/docs`.

Start the API without Docker:

```bash
uv sync
uv run api
```

Query a dataset with:

```bash
curl -G 'http://127.0.0.1:8000/datasets/hits/query' \
  --data-urlencode 'indexes=UserID,EventDate' \
  --data-urlencode 'values=15985305027620249815,2013-07-15' \
  --data-urlencode 'fields=WatchID,EventDate' \
  --data-urlencode 'limit=100'
```

The query parameters are:

- `indexes`: comma-separated condition columns
- `values`: comma-separated values in the same order as `indexes`
- `fields`: comma-separated returned columns, or `*` for every column
- `limit`: maximum number of rows to return

By default, the response includes every column and up to 1,000 rows.

For the complete executable workflow, see [`notebooks/table_operations.ipynb`](notebooks/table_operations.ipynb).
