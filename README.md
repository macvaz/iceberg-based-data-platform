# Lakehouse architecture with random access

A benchmarking project for evaluating random-access and filtered query performance across table formats, query engines, and object storage.

## Index

1. [Description](#1-description)
2. [Technologies](#2-technologies)
3. [Data architecture](#3-data-architecture)
4. [Docker and S3 setup](#4-docker-compose)
5. [Notebooks](#5-notebooks)
6. [Cheat sheet](#6-cheat-sheet)

## 1. Description

This repository focuses on the `aggregated_risk` table, backed by a Lance dataset, with Apache Parquet as an optional comparison format. It covers schema-driven data generation, catalog registration, scalar-index lookups, projection pushdown, and querying with DuckDB, Polars, and the Lance API.

The target architecture uses a **table catalog** as the metadata and table-management layer and **SeaweedFS** as the S3-compatible object-storage provider. SeaweedFS stores table data and related catalog artifacts. Clients resolve registered tables through the catalog and access standalone comparison files through S3.

### 1.1 Project layout

The main source code, tests, and project configuration are organized as follows:

```text
.
├── README.md
├── bin/                         # Local service and S3 helper scripts
├── docker/
│   ├── compose.yaml
│   └── query-api/Dockerfile
├── docs/                        # Architecture, setup, and usage guides
├── notebooks/                   # Interactive examples and benchmarks
├── pyproject.toml
├── uv.lock
├── tests/                       # API, data model, and generator tests
├── src/
│   ├── api/
│   │   ├── models/              # API request/response models
│   │   ├── queries/             # DuckDB, Polars, and native Lance queries
│   │   ├── routes/              # Catalog, table, generator, and query routes
│   │   └── services/
│   ├── commons/
│   │   ├── data_generator/      # Schema-driven synthetic data generation
│   │   ├── datamodel/
│   │   │   └── aggregated_risk/
│   │   └── lance/               # Catalog, registration, and index operations
│   └── etl/                     # Partition-reading examples
└── .opencode/                   # Project-level OpenCode configuration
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
| FastAPI / Uvicorn | HTTP API for registered tables and indexed lookups |
| Lance catalog | Metadata, namespace, table, and snapshot discovery layer |
| SeaweedFS | S3-compatible object-storage provider |
| Docker Compose | Local API and SeaweedFS environment |
| `uv` | Python dependency and command management |

## 3. Data architecture

### 3.1 Data access

The registered `aggregated_risk` Lance table is backed by a Lance dataset partitioned by `month` and can use BTREE indexes on fields such as `holder_id` and `date_time`. Parquet remains an optional portable comparison format. The table catalog exposes registered table locations and schemas without requiring applications to hard-code object-store paths.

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

The table catalog resolves registered Lance table names, storage locations, schemas, and versions. SeaweedFS supplies the S3-compatible object store and stores the physical Lance data as well as optional standalone Parquet comparison files. A physical dataset is not an API table unless it is registered and has a supported `TableDefinition`; Parquet comparison files are accessed directly through S3.

### 3.2 TableDefinition example

A `TableDefinition` is the application-level contract for a table: it describes
its columns and domains, business key, partitioning, and indexes. The catalog
API returns this metadata, and the generator and table operations use it to
validate and work with registered tables. Here is a shortened excerpt of the
real `aggregated_risk` definition:

```python
AGGREGATED_RISK_TABLE = TableDefinition(
    name="aggregated_risk",
    description=(
        "CIR aggregated risk report: one row per holder, data date and combination "
        "of the dimension columns. Amounts in thousand EUR."
    ),
    business_key=("holder_id", "month"),
    columns=(
        ColumnDefinition(
            "holder_id",
            pa.string(),
            length=11,
            domain_expr="ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN",
        ),
        ColumnDefinition("date_time", pa.timestamp("us")),
        ColumnDefinition("month", pa.int32()),
        ColumnDefinition("risk_type", pa.string(), length=32),
        # The full definition also declares dimension and amount columns.
    ),
    partition_columns=("month",),
    index_columns=("date_time", "holder_id"),
)
```

See the complete [`aggregated_risk` TableDefinition](src/commons/datamodel/aggregated_risk/table.py)
for all columns and their domains.

### 3.3 Bucket layout

SeaweedFS uses the `LANCE_CATALOG_BUCKET` setting from `.env` as the shared lakehouse bucket. In the current environment, that bucket is `lakehouse`:

```text
s3://lakehouse/
├── lance/                   # Lance Directory Catalog root
│   ├── __manifest/          # V2 namespace and table manifest table
│   ├── curated/             # Curated-domain namespace
│   │   └── aggregated_risk/
│   │       ├── _transactions/
│   │       ├── _versions/
│   │       ├── data/
│   │       ├── month=202601.lance/
│   │       ├── month=202602.lance/
│   │       └── month=202603.lance/
├── iceberg/                 # PyIceberg warehouse
│   └── curated/
│       └── aggregated_risk/
└── staging/
    └── parquet/             # Parquet datasets
        └── aggregated_risk.parquet
```

The Lance catalog is rooted at `s3://lakehouse/lance/`, and the Iceberg warehouse is rooted at `s3://lakehouse/iceberg/`. Staged Parquet files remain under `s3://lakehouse/staging/`. Each format keeps its table data and metadata under its respective root.

Lifecycle policies should apply only to `landing/` and `archive/`. Do not expire Lance `_versions/` or `_transactions/` objects for active tables, because those objects participate in snapshots and ACID commits.

### 3.4 Table formats


| Format | Role in this project | Main access pattern |
|---|---|---|
| Lance | Indexed primary benchmark format | Native Lance scanner, BTREE scalar indexes, and projection pushdown |
| Apache Iceberg | Alternative table format | PyIceberg SQL catalog backed by SQLite, with table data in the shared S3 warehouse |
| Apache Parquet | Scan and compatibility baseline | Parallel column scans with DuckDB or Polars |


## 4. Docker compose

With Docker Compose running, these services are available on the host:

| Docker service | Purpose | Local URLs |
|---|---|---|
| `query-api` | Table catalog, table management, generation, and query endpoints | [Interactive API docs](http://localhost:8000/docs) |
| `seaweedfs` | S3-compatible object storage and its management interfaces | [Bucket URL](http://localhost:8888/buckets/lakehouse/) |

The compose reads a `.env file` with the credentials for accesing seaweedFS. The disposable .env variables stored in the repo can be reused for simplicity.

Basic commands for starting the compose:

| Command | Purpose |
|---|---|
| `bin/start-docker-compose.sh --build` | Build the docker images and start docker compose (use it the first time). |
| `bin/start-docker-compose.sh` | Start docker compose without building images. |

See [Docker and S3 setup](docs/docker-setup.md) for a detailed description about starting local services, configuring environment variables and provisioning the bucket.

## 5. Notebooks

The notebooks provide hands-on examples for preparing an S3-backed Parquet
comparison dataset and querying it alongside the catalog-registered Lance
table:

| Notebook | What it covers |
|---|---|
| [`prepare_parquet_datasets.ipynb`](notebooks/prepare_parquet_datasets.ipynb) | Opens the `aggregated_risk` Lance partition for month `202603` and uses Polars to write that partition to the configured Parquet comparison object. Run this first when preparing the Parquet input. |
| [`time_comparison.ipynb`](notebooks/time_comparison.ipynb) | Runs sample filtered reads with Polars against Lance and Parquet; reads Parquet with DuckDB; compares DuckDB queries over Lance and Parquet; and inspects native Lance scanner plans. |

Both notebooks use the `curated.aggregated_risk` catalog entry and S3-backed
storage. The comparison notebook's sample month and holder ID are set in the
cells, so adjust them to match the data you have loaded. Its displayed elapsed
times are useful for exploring the access paths, but are not a controlled
benchmark: results depend on data size, cache state, and the environment.

Configure the S3 credentials and endpoint before running the notebooks; see
[Docker and S3 setup](docs/docker-setup.md). The project dependencies can be
installed with `uv sync`.

### Spark Iceberg replacement ETL

`src/etl/iceberg_merge.py` replaces rows for each business key in an input
Parquet batch. The CLI resolves the target `TableDefinition` and uses its
`business_key` and `partition_columns`; it retains other keys in affected
partitions and commits them in one Iceberg overwrite. Partition columns must be
part of the business key. Run it in a Spark environment with the Iceberg Spark
runtime and a configured catalog that points to the same Iceberg table:

```bash
spark-submit --conf <your-iceberg-spark-catalog-options> \
  src/etl/iceberg_merge.py --source s3://lakehouse/staging/updates.parquet \
  --target curated.aggregated_risk
```

Spark and its Iceberg runtime are not installed by `uv sync`; catalog and S3
settings must be supplied to Spark separately.

## 6. Cheat sheet

### 6.1 Installation

| Command | Purpose |
|---|---|
| `uv sync` | Install the project and its dependencies. |


### 6.2 Starting the service 

Complete serive is define in a docker compose

| Command | Purpose |
|---|---|
| `bin/start-docker-compose.sh` | Start the local SeaweedFS and API services. |
| `bin/create-s3-catalog.sh` | Create configured S3 bucket (only first time) |
| `bin/stop-docker-compose.sh` | Stop the local S3 service |

### 6.3 FastAPI REST endpoints

All FastAPI REST endpoints are available here: [API documentation](http://localhost:8000/docs) 

#### Catalog

| Operation | Purpose |
|---|---|
| `GET /catalog` | List available table definitions. |
| `GET /catalog/definition?table_name=...` | Inspect schema, domains, partitions, indexes, and the estimated maximum record payload size in bytes. |

The reported record size sums the fixed-width type sizes and declared string
lengths, assuming ASCII text; it does not include Arrow or storage-format
overhead. Variable-width string and binary columns need a declared length for
this estimate.

#### Table management

| Endpoint | Purpose |
|---|---|
| `PUT /tables?table_name=...` | Register a table from its `TableDefinition` |
| `PUT /tables/indexes?table_name=...&partition_value=...` | Create or rebuild the indexes declared in the TableDefinition; provide `partition_value` for partitioned tables. |
| `DELETE /tables?table_name=...` | Delete a registered table. |

#### Data generator

| Endpoint | Purpose |
|---|---|
| `POST /tables/data?table_name=...` | Generate and write data for a TableDefinition partition. |

#### Queries

| Endpoint | Purpose |
|---|---|
| `GET /tables/query?table_name=...` | Query a table by different filtering criteria. |

### 6.4 Local S3 deployment

Start the local SeaweedFS and API containers, load host credentials and endpoint settings, and provision the catalog bucket:

```bash
source bin/env.sh

bin/start-docker-compose.sh
```

Inspect buckets and objects, upload a Parquet file, or stop the local deployment:

```bash
aws s3 ls

aws s3 cp datasets/aggregated_risk.parquet s3://datalake/staging/parquet/aggregated_risk.parquet

aws s3 ls s3://datalake/staging/parquet/

# Stoping the service
bin/start-docker-compose.sh
```

The example writes `s3://lakehouse/staging/parquet/aggregated_risk.parquet`.

### 6.5 Opencode

This repository includes a project-level OpenCode configuration in
`.opencode/opencode.json`. See the [OpenCode guide](docs/opencode.md) for its
context limits, automatic compaction settings, and how the project configuration
is applied.
