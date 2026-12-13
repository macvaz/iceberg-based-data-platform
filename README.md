# Lakehouse architecture with random access

A benchmarking project for evaluating random-access and filtered Iceberg query performance across query engines and object storage.

## Index

1. [Description](#1-description)
2. [Technologies](#2-technologies)
3. [Data architecture](#3-data-architecture)
4. [Docker and S3 setup](#4-docker-compose)
5. [Notebooks](#5-notebooks)
6. [Cheat sheet](#6-cheat-sheet)

## 1. Description

This repository focuses on the `aggregated_risk` Iceberg table, with standalone Apache Parquet files as an optional comparison baseline. Iceberg is the only supported table format. The project covers schema-driven data generation, catalog registration, filtered lookups, projection pushdown, and querying with DuckDB and Polars.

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
├── packages/
│   ├── api/                     # FastAPI library and its tests
│   ├── commons/                 # Shared classes and utilities for data modelling and processing
│   ├── etl/                     # Spark-based ETL jobs
│   └── tables/                  # Declarative datamodel definition
└── .opencode/                   # Project-level OpenCode configuration
```

Each workspace member is an installable library with source under `src/` and
package-local tests under `tests/`.

| Package | Responsibility |
|---|---|
| `api` | FastAPI routes and query engine for catalog discovery and Iceberg queries |
| `commons` | Shared classes and utilities for data modelling and processing |
| `etl` | Spark-based ETL jobs (including synthetic data generation and catalog management) |
| `tables` | Declarative datamodel definition |

### 1.2 Package dependencies

```mermaid
flowchart TD
    api["api"]
    etl["etl"]
    tables["tables"]
    commons["commons"]

    api --> tables
    api --> commons
    etl --> commons
    etl --> tables
    tables --> commons
```

## 2. Technologies

| Technology | Purpose |
|---|---|
| Python 3.12 | Application and benchmark runtime |
| Apache Iceberg / PyIceberg | Table storage, snapshots, filtering, and partition pruning |
| Apache Parquet | Baseline columnar file format and full-scan comparison |
| PyArrow | Arrow tables and interoperability |
| Polars | DataFrame query and Iceberg/Parquet comparison |
| DuckDB | SQL and parallel scan benchmark engine |
| FastAPI / Uvicorn | HTTP API for registered tables and filtered lookups |
| Iceberg REST catalog | Metadata, namespace, table, and snapshot discovery layer |
| SeaweedFS | S3-compatible object-storage provider |
| Docker Compose | Local API and SeaweedFS environment |
| `uv` | Python dependency and command management |

## 3. Data architecture

### 3.1 Data access

The registered `aggregated_risk` Iceberg table is partitioned by `month`. FastAPI filters and projects table data through DuckDB. Standalone Parquet files remain an optional portable comparison baseline. The table catalog exposes registered table locations and schemas without requiring applications to hard-code object-store paths.

```mermaid
flowchart LR
    API["<b>QUERY-API</b><br/><br/>FastAPI <br /> DuckDB"]
    Catalog["<b>ICEBERG-<br/>CATALOG</b><br/><br/>REST catalog"]

    subgraph SparkService["<b>SPARK</b>"]
        direction TB
        SparkBusiness["Business<br/>jobs"]
        SparkOperational["Operational<br/>jobs<br/>(table creation)"]
    end

    SeaweedFS["<b>SEAWEEDFS</b><br/><br/>S3 store"]

    subgraph ColorKey["<b>COLOR KEY</b>"]
        direction TB
        PlatformLegend["Docker containers"]
        JobsLegend["Spark jobs"]
    end

    API -->|"reads table metadata"| Catalog
    API -->|"reads table data (S3)"| SeaweedFS
    SparkService -->|"commits Iceberg metadata"| Catalog
    SparkService -->|"writes table files (S3)"| SeaweedFS

    classDef outer fill:#e8f1f8,stroke:#4a6a82,stroke-width:1px
    classDef sparkJob fill:#fff2cc,stroke:#b38f00,stroke-width:1px
    class API,Catalog,SeaweedFS,PlatformLegend outer
    class SparkBusiness,SparkOperational,JobsLegend sparkJob
    style SparkService fill:#e8f1f8,stroke:#4a6a82,stroke-width:1px
    style ColorKey fill:#ffffff,stroke:#ffffff
```

FastAPI uses DuckDB for Iceberg queries and exposes supported table definitions
for discovery; it does not manage tables or generate data. Spark remains
available for separate ETL workflows that write Iceberg data files to
`seaweedfs` and commit metadata to `iceberg-catalog`. The catalog resolves
registered table names, storage locations, schemas, and snapshots; `seaweedfs`
also stores optional standalone Parquet comparison files. A physical dataset
is not an API table unless it is registered and has a supported
`TableDefinition`; Parquet comparison files are accessed directly through S3.

### 3.2 TableDefinition example

A `TableDefinition` is the application-level contract for a table: it describes
its columns and domains, business key, and partitioning. The catalog API returns
this metadata for discovery. Here is a shortened excerpt of the real
`aggregated_risk` definition:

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
)
```

See the complete [`aggregated_risk` TableDefinition](packages/tables/src/tables/aggregated_risk/table.py)
for all columns and their domains.

### 3.3 Bucket layout

SeaweedFS uses the `ICEBERG_CATALOG_BUCKET` setting from `.env` as the shared lakehouse bucket. In the current environment, that bucket is `lakehouse`:

```text
s3://lakehouse/
├── iceberg/                 # PyIceberg warehouse
│   └── curated/
│       └── aggregated_risk/
└── staging/
    └── parquet/             # Parquet datasets
        └── aggregated_risk.parquet
```

The Iceberg warehouse is rooted at `s3://lakehouse/iceberg/`. Staged Parquet files remain under `s3://lakehouse/staging/`.

Lifecycle policies should apply only to `landing/` and `archive/`. Do not expire active Iceberg metadata or data files; use Iceberg snapshot expiration and orphan-file maintenance instead.

### 3.4 Table formats


| Format | Role in this project | Main access pattern |
|---|---|---|
| Apache Iceberg | Only supported table format | Apache Iceberg REST fixture catalog, with table data in the shared S3 warehouse |
| Apache Parquet | Standalone file baseline, not a registered table format | Parallel column scans with DuckDB or Polars |


## 4. Docker compose

The Compose file provides four services. Their host-accessible endpoints (or
the way to access them, for services without an HTTP API) are:

| Docker service | Purpose | Local endpoints / access |
|---|---|---|
| `query-api` | Catalog discovery and Iceberg query API | [API docs](http://localhost:8000/docs); API base `http://localhost:8000` |
| `iceberg-catalog` | Apache Iceberg REST catalog | REST API `http://localhost:8181` |
| `seaweedfs` | S3-compatible object storage and management interfaces | S3 API `http://localhost:8333`; filer UI [http://localhost:8888](http://localhost:8888); master UI/API [http://localhost:9333](http://localhost:9333); volume server `http://localhost:18080` |
| `spark` | Spark SQL client configured for the Iceberg REST catalog and SeaweedFS | No host port/API; run commands with `docker compose -f docker/compose.yaml exec spark /opt/spark/bin/spark-sql` |

Compose reads a `.env` file for the SeaweedFS credentials. The disposable
`.env` values stored in the repo can be reused for simplicity.

Basic commands for starting the compose:

| Command | Purpose |
|---|---|
| `bin/start-docker-compose.sh --build` | Build the docker images and start docker compose (use it the first time). |
| `bin/start-docker-compose.sh` | Start docker compose without building images. |

See [Docker and S3 setup](docs/docker-setup.md) for a detailed description about starting local services, configuring environment variables and provisioning the bucket.

## 5. Notebooks

The notebooks provide hands-on examples for preparing an S3-backed Parquet
comparison dataset and querying it alongside the catalog-registered Iceberg
table:

| Notebook | What it covers |
|---|---|
| [`prepare_parquet_datasets.ipynb`](notebooks/prepare_parquet_datasets.ipynb) | Exports the current Iceberg table to standalone Parquet comparison files and compares their layouts with DuckDB. |
| [`time_comparison.ipynb`](notebooks/time_comparison.ipynb) | Compares filtered Iceberg and Parquet reads with Polars and DuckDB. |
| [`time_comparison_iceberg.ipynb`](notebooks/time_comparison_iceberg.ipynb) | Compares Polars/PyIceberg and DuckDB reads of the current Iceberg table. |

The notebooks use the `curated.aggregated_risk` catalog entry and S3-backed
storage. The comparison notebook's sample month and holder ID are set in the
cells, so adjust them to match the data you have loaded. Its displayed elapsed
times are useful for exploring the access paths, but are not a controlled
benchmark: results depend on data size, cache state, and the environment.

Configure the S3 credentials and endpoint before running the notebooks; see
[Docker and S3 setup](docs/docker-setup.md). The project dependencies can be
installed with `uv sync --all-packages`.

## 6. Cheat sheet

### 6.1 Installation

| Command | Purpose |
|---|---|
| `uv sync --all-packages` | Install all workspace packages and development tools. |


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
| `GET /catalog/definition?table_name=...` | Inspect schema, domains, partitions, and the estimated maximum record payload size in bytes. |

The reported record size sums the fixed-width type sizes and declared string
lengths, assuming ASCII text; it does not include Arrow or storage-format
overhead. Variable-width string and binary columns need a declared length for
this estimate.

#### Queries

| Endpoint | Purpose |
|---|---|
| `GET /tables/query?table_name=...&filter_columns=...&values=...` | Query a table using comma-separated filter columns and corresponding values. `filter_columns` defaults to `month`; `values` defaults to `202603`. |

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

### 6.5 ETL table operations

With the workspace dependencies installed and Spark Connect available at
`SPARK_CONNECT_URL` (default `sc://localhost:15002`), use the ETL CLI to manage
registered tables and generate synthetic data:

```bash
uv run etl create-table aggregated_risk --namespace curated
uv run etl generate-data aggregated_risk --row-count 1000 --month 202603 --seed 7
uv run etl drop-table aggregated_risk --namespace curated
```

`--month` is required when generating data for a table partitioned by month.
The generation command supports `append`, `overwrite`, and `create` write modes
(`append` is the default).

### 6.6 Opencode

This repository includes a project-level OpenCode configuration in
`.opencode/opencode.json`. See the [OpenCode guide](docs/opencode.md) for its
context limits, automatic compaction settings, and how the project configuration
is applied.

| Package | Responsibility |
|---|---|
| `api` | FastAPI routes and query engine for catalog discovery and Iceberg queries |
| `commons` | Shared data model and SQL helpers, Iceberg catalog/environment utilities, and Arrow-based synthetic data generation |
| `etl` | Spark-based DataFrame generation and ETL helpers |
| `tables` | Registered table definitions, domains, and table registry |
