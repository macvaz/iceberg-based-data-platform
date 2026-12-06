# Lakehouse architecture with random access

A benchmarking project for evaluating random-access and filtered query performance across table formats, query engines, and object storage.

## Index

1. [Description](#1-description)
2. [Technologies](#2-technologies)
3. [Data architecture](docs/data-architecture.md)
4. [Lance tools](docs/lance-tools.md)
5. [Query performance](docs/query-performance.md)
6. [Docker and S3 setup](docs/docker-setup.md)
7. [Cheat sheet](#7-quick-reference)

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

See [Data architecture](docs/data-architecture.md) for the catalog and object-store layout, data-access flow, and the roles of Lance and Parquet.

## 4. Lance tools

See [Lance tools](docs/lance-tools.md) for TableDefinition-driven registration, data generation, index creation/rebuild, and table deletion.

## 5. Query performance

See [Query performance](docs/query-performance.md) for REST query parameters, Lance response metrics, and benchmark comparisons.

## 6. Docker and S3 setup

See [Docker and S3 setup](docs/docker-setup.md) for starting local services, configuring environment variables, provisioning the bucket, and using the query API.

## 7. Cheat sheet

### 7.1 Installation

| Command | Purpose |
|---|---|
| `uv sync` | Install the project and its dependencies. |


### 7.2 Starting the service 

Complete serive is define in a docker compose

| Command | Purpose |
|---|---|
| `bin/start-docker-compose.sh` | Start the local SeaweedFS and API services. |
| `bin/create-s3-catalog.sh` | Create configured S3 bucket (only first time) |
| `bin/stop-docker-compose.sh` | Stop the local S3 service |

### 7.3 FastAPI REST endpoints

All FastAPI REST endpoints are available here: [API documentation](http://localhost:8000/docs) 

#### Catalog

| Operation | Purpose |
|---|---|
| `GET /catalog` | List available table definitions. |
| `GET /catalog/definition?table_name=...` | Inspect schema, domains, partitions, and declared indexes|

#### Table management

| Endpoint | Purpose |
|---|---|
| `PUT /tables?table_name=...` | Register a table from its `TableDefinition` |
| `PUT /tables/indexes?table_name=...` | Create or rebuild the indexes declared in the TableDefinition. |
| `DELETE /tables?table_name=...` | Delete a registered table. |

#### Data generator

| Endpoint | Purpose |
|---|---|
| `POST /tables/data?table_name=...` | Generate and write data for a TableDefinition partition. |

#### Queries

| Endpoint | Purpose |
|---|---|
| `GET /tables/query?table_name=...` | Query a table by different filtering criteria. |

### 7.4 Local S3 deployment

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

### 7.5 Opencode

This repository includes a project-level OpenCode configuration in
`.opencode/opencode.json`. See the [OpenCode guide](docs/opencode.md) for its
context limits, automatic compaction settings, and how the project configuration
is applied.
