# Lakehouse architecture with random access

## Index

1. [Description](#1-description)
2. [Technologies](#2-technologies)
3. [Data architecture](#3-data-architecture)
4. [Docker and S3 setup](#4-docker-compose)
5. [Notebooks](#5-notebooks)
6. [Cheat sheet](#6-cheat-sheet)

## 1. Description

This project explores a **lakehouse architecture** that uses Apache Iceberg as its 
table format and catalog. 

This Iceberg-based data platform supports metadata-driven access and changes to
business tables through two distinct paths:

* **Random reads:** A DuckDB-backed FastAPI query service serves infrequent,
  low-concurrency lookups for user-facing applications. Callers can discover
  registered table definitions, filter rows by column values, choose returned
  columns, and bound the result size. The API reads Iceberg data from S3 and is
  read-only; it does not create tables or change their contents.
* **Batch-oriented processing:** PySpark jobs use registered table metadata to
  manage Iceberg tables, generate data, apply changes, and check data against
  business rules.

Tables are described by metadata-driven
[`TableDefinition`s](packages/commons/src/commons/datamodel/definitions.py),
which capture column names and types, nullability, allowed domains and ranges,
business keys, partition columns, and other table properties. The API uses
definitions to expose table data with random access. Spark uses the
same definitions to drive the following reusable jobs, keeping table-specific
rules in the data model instead of duplicating them in individual operations:

* **Synthetic data generation:** Builds Spark DataFrames with the declared
  schema and generates values from column types, domains, and constraints.
  Business-key metadata guides generation of suitable key values, while the
  table definition's partition columns are applied when creating the Iceberg
  table. Generated rows can initialize, append to, or overwrite that table.
* **Metadata-driven DML:** Constructs Iceberg `MERGE` operations from the
  table's columns and business key. Matching keys update the corresponding
  non-key columns; new keys are inserted. The merge logic is shared, so table
  definitions provide the table-specific details rather than hand-written
  merge statements for each table.
* **Table cataloguing:** Creates Iceberg namespaces and tables using schemas
  and partitioning derived from the registered definitions, and supports
  dropping catalog tables. The catalog remains the source of table locations
  and metadata used by Spark and the query API.
* **Input validation:** Evaluates business validation expressions supplied in a
  domain-specific [`formula language`](packages/jobs/src/jobs/validations/formulas/module-level.csv).
  Those formulas are translated into Spark columnar expressions executed in a distributed manner. 

[`Docker Compose`](docker/compose.yaml) provides a local environment for the
architecture, bringing up SeaweedFS for S3-compatible storage, the Iceberg REST
catalog, a Spark container for running data-processing jobs and the query API. Separate
Dockerfiles build the query API and Spark images.


### 1.1 Project layout

All project code is written in **Python** and organized as a **monorepo** with four
distribution packages. `uv` is the selected project-management tool.

The main source code, tests, and project configuration are organized as follows:

```text
.
├── README.md
├── bin/                         # Local service and S3 helper scripts
├── docker/
│   ├── compose.yaml
│   ├── query-api/
│   │   ├── Dockerfile           # Query API image
│   ├── spark/
│   │   ├── Dockerfile           # Spark submit image
│   │   └── spark-defaults.conf
│   └── s3.json                  # SeaweedFS S3 configuration
├── docs/                        # Architecture, setup, and usage guides
├── notebooks/                   # Interactive examples and benchmarks
├── pyproject.toml
├── uv.lock
├── packages/
│   ├── api/                     # FastAPI library and its tests
│   ├── commons/                 # Shared classes and utilities for data modelling and processing
│   ├── jobs/                    # Spark-based ETL jobs
│   └── datamodel/               # Declarative data model definitions
└── .opencode/                   # Project-level OpenCode configuration
```

Each workspace member is an installable library with source under `src/` and
package-local tests under `tests/`.

| Package | Responsibility |
|---|---|
| `api` | FastAPI routes and query engine for catalog discovery and Iceberg queries |
| `commons` | Shared classes and utilities for data modelling and processing |
| `jobs` | Spark-based ETL jobs (including synthetic data generation and catalog management) |
| `datamodel` | Declarative data model definitions |

### 1.2 Package dependencies

```mermaid
flowchart TD
    api["api"]
    jobs["jobs"]
    datamodel["datamodel"]
    commons["commons"]

    api --> datamodel
    api --> commons
    jobs --> commons
    jobs --> datamodel
    datamodel --> commons
```

`commons` provides generic metadata-driven classes and utilities.

`datamodel` defines the business table metadata used by the API and Spark jobs.

`api` provides REST-based metadata discovery and filtered, projected reads.

`jobs` provides metadata-driven Spark operations for creating, populating, and
merging business tables.

## 2. Technologies

### Development technologies

| Technology | Version used | Purpose |
|---|---|---|
| Python | 3.12 | Application and benchmark runtime |
| Apache Spark / PySpark | 4.1.1 | Batch ETL and table operations |
| Apache Iceberg | Spark runtime 1.11.0 | Table storage, snapshots, filtering, and partition pruning |
| DuckDB | 2.0.1 | SQL and parallel scan benchmark engine |
| FastAPI / Uvicorn | 0.165.0 / 0.54.0 | HTTP API for registered tables and filtered lookups |

### Interactive and exploration technologies

| Technology | Version used | Purpose |
|---|---|---|
| Jupyter notebooks | `.ipynb` | Interactive examples and exploratory query benchmarks |
| IPython / IPykernel | Pinned in `uv.lock` | Interactive Python environment and Jupyter kernel |
| Polars / Polars-Iceberg | Pinned in `uv.lock` | Optional DataFrame and Iceberg exploration libraries |

These dependencies are included in the root project's optional `notebooks`
extra.

### Project management technologies

| Technology | Version used | Purpose |
|---|---|---|
| `uv` | Not pinned | Python workspace, dependency, and command management |
| pytest | 9.2.0 | Automated test execution |
| Ruff | 0.17.6 | Linting and code formatting |
| ty | 1.2.0 | Static type checking |

### Deployment technologies

| Technology | Version used | Purpose |
|---|---|---|
| Docker | Not pinned | Container images for the query API and Spark jobs |
| Docker Compose | Not pinned | Local orchestration of the API, Spark, catalog, and storage services |
| Iceberg REST catalog | 1.10.1 | Metadata, namespace, table, and snapshot discovery layer |
| SeaweedFS | `latest` (not pinned) | S3-compatible object-storage provider |

## 3. Data architecture

### 3.1 Metadata-driven table definitions

A `TableDefinition` is the application-level metadata contract for a table. It
describes the columns and their types and domains, the business key, and the
partitioning. Spark ETL tools use these definitions for schema-driven data
generation and table creation; the API uses registered definitions for table
discovery and query validation.

For example, the `riesgo_agregado` definition declares its business key and
fproceso partition, along with column metadata. Column types use the project's
backend-independent type constructors:

```python
from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import int32, string, timestamp

RIESGO_AGREGADO_TABLE = TableDefinition(
    name="riesgo_agregado",
    description=(
        "CIR aggregated risk report: one row per holder, data date and combination "
        "of the dimension columns. Amounts in thousand EUR."
    ),
    business_key=("holder_id", "fproceso"),
    columns=(
        ColumnDefinition(
            "holder_id",
            string(),
            length=11,
            domain_expr="ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN",
        ),
        ColumnDefinition("date_time", timestamp("us", timezone="UTC")),
        ColumnDefinition("fproceso", int32()),
        ColumnDefinition("risk_type", string(), length=32),
        # The full definition also declares dimension and amount columns.
    ),
    partition_columns=("fproceso",),
)
```

See the complete [`riesgo_agregado` TableDefinition](packages/datamodel/src/datamodel/tables/exposed/riesgo_agregado.py)
for all columns and their domains.

### 3.2 Metadata-driven workflows and data flow

A new or ad hoc table starts with a `TableDefinition` that follows the shared
metadata contract: a table name and description, typed columns and domains,
business keys, and partitioning. Registering a definition makes its schema and
constraints available to reusable tooling, instead of embedding table-specific
assumptions in each operation.

The metadata contract can drive generic tools such as:

* **Data generators** that create schema-valid records using column domains and
  business keys.
* **Catalog management** for table-creation statements and
  schema operations from column and partition metadata. Other maintenance operations 
  like file compaction are also included here. 
* **SQL-based update commands** that use declared business keys and column metadata
  to build consistent updates or merges.
* **Formula engine for validating** regulatory financial reporting.

Spark performs overnight batch writes, while DuckDB through FastAPI serves
infrequent, low-concurrency random reads with filtering and projection
pushdown.

```mermaid
flowchart TB
    subgraph ColorKey[" "]
        direction LR
        PlatformLegend["Docker containers"]
        JobsLegend["Spark jobs"]
        DeveloperLegend["Developer machine"]
        PlatformLegend ~~~ JobsLegend ~~~ DeveloperLegend
    end

    subgraph DataFlow[" "]
        direction LR
        subgraph DeveloperMachine["<b>DEVELOPER MACHINE</b>"]
            direction TB
            DevCLI["CLI tools"]
            DevNotebooks["Notebooks"]
        end

        API["<b>QUERY-API</b><br/><br/>FastAPI <br /> DuckDB"]
        Catalog["<b>ICEBERG-<br/>CATALOG</b><br/><br/>REST catalog"]

        subgraph SparkService["<b>SPARK</b>"]
            direction TB
            SparkGenerate["<b>Data generation <br /> jobs</b><br/><br/>synthetic records"]
            SparkDDL["<b>Catalog jobs</b><br/><br/>table creation<br/>and <br />maintenance"]
            SparkDML["<b>SQL-based <br />ETL jobs</b><br/><br/>data preparation and updates"]
            SparkValidation["<b>Validation jobs</b><br/><br/>intra/inter <br /> module <br /> formulas"]
        end

        SeaweedFS["<b>SEAWEEDFS</b><br/><br/>S3 store"]

        DeveloperMachine -->|"Spark Connect"| SparkService
        DeveloperMachine -->|"HTTP"| API
        API -->|"reads table metadata"| Catalog
        API -->|"reads table data (S3)"| SeaweedFS
        SparkService -->|"commits Iceberg metadata"| Catalog
        SparkService -->|"writes table files / <br/> compact table files"| SeaweedFS
    end
    ColorKey ~~~ DataFlow

    classDef outer fill:#e8f1f8,stroke:#4a6a82,stroke-width:1px
    classDef sparkJob fill:#fff2cc,stroke:#b38f00,stroke-width:1px
    classDef platformLegend fill:#e8f1f8,stroke:#4a6a82,stroke-width:1px,font-size:12px,padding:0px
    classDef jobsLegend fill:#fff2cc,stroke:#b38f00,stroke-width:1px,font-size:12px,padding:0px
    classDef developerLegend fill:#f3e8ff,stroke:#7652a3,stroke-width:1px,font-size:12px,padding:0px
    class API,Catalog,SeaweedFS outer
    class SparkGenerate,SparkDDL,SparkDML,SparkValidation sparkJob
    class PlatformLegend platformLegend
    class JobsLegend jobsLegend
    class DeveloperLegend developerLegend
    style SparkService fill:#e8f1f8,stroke:#4a6a82,stroke-width:1px,padding:16px
    style DeveloperMachine fill:#f3e8ff,stroke:#7652a3,stroke-width:1px,padding:16px
    style ColorKey fill:#ffffff,stroke:#777777,stroke-width:1px,padding:2px
    style DataFlow fill:transparent,stroke:transparent
```

Spark writes Iceberg data files to `seaweedfs` and commits table metadata to
`iceberg-catalog`. The catalog resolves registered names, locations, schemas,
and snapshots. The API discovers registered definitions and uses DuckDB to
query table data from S3; it does not create tables or generate data.

### 3.3 Bucket layout

SeaweedFS uses the `ICEBERG_CATALOG_BUCKET` setting from `.env` as the shared lakehouse bucket. In the current environment, that bucket is `lakehouse`:

```text
s3://lakehouse/
├── iceberg/                 # Iceberg warehouse
│   └── modeled/
│       └── riesgo_agregado/
```

The Iceberg warehouse is rooted at `s3://lakehouse/iceberg/`.

Lifecycle policies should apply only to `landing/` and `archive/`. Do not expire active Iceberg metadata or data files; use Iceberg snapshot expiration and orphan-file maintenance instead.

## 4. Docker compose

The Compose file provides four services. Their host-accessible endpoints (or
the way to access them, for services without an HTTP API) are:

| Docker service | Purpose | Local endpoints / access |
|---|---|---|
| `query-api` | Catalog discovery and Iceberg query API | [API docs](http://localhost:8000/docs); API base `http://localhost:8000` |
| `iceberg-catalog` | Apache Iceberg REST catalog | REST API `http://localhost:8181` |
| `seaweedfs` | S3-compatible object storage and management interfaces | S3 API `http://localhost:8333`; filer UI [http://localhost:8888](http://localhost:8888); master UI/API [http://localhost:9333](http://localhost:9333); volume server `http://localhost:18080` |
| `spark` | Spark Connect server configured for the Iceberg REST catalog and SeaweedFS | Connect URL `sc://localhost:15002`; [Spark UI](http://localhost:4040) |

Compose reads a `.env` file for the SeaweedFS credentials. The disposable
`.env` values stored in the repo can be reused for simplicity.

Basic commands for starting the compose:

| Command | Purpose |
|---|---|
| `bin/start-docker-compose.sh --build` | Build the docker images and start docker compose (use it the first time). |
| `bin/start-docker-compose.sh` | Start docker compose without building images. |

See [Docker and S3 setup](docs/docker-setup.md) for a detailed description about starting local services, configuring environment variables and provisioning the bucket.

## 5. Notebooks

These notebooks provide hands-on examples of defining tables from CRG file
layouts, querying and preparing data from the catalog-registered Iceberg table,
and validating data:

| Notebook | What it covers |
|---|---|
| [`from_module_to_tables.ipynb`](notebooks/from_module_to_tables.ipynb) | Derives five Module I detail-table definitions from the CRG file layout, carries DI000 declaration context into each table, and illustrates recommended business keys. |
| [`iceberg_engine_benchmark.ipynb`](notebooks/iceberg_engine_benchmark.ipynb) | Benchmarks DuckDB reads of the current Iceberg table and inspects its query profile. |
| [`prepare_parquet_datasets.ipynb`](notebooks/prepare_parquet_datasets.ipynb) | Exports the Iceberg table to ordered, unordered, and randomly shuffled Parquet datasets, then compares DuckDB lookup timings and query I/O metrics. |
| [`validation_engine.ipynb`](notebooks/validation_engine.ipynb) | Runs the `jobs` validation engine against the module-level formula CSV and inspects holder/fproceso-level rule violations. |
| [`comet_benchmark.ipynb`](notebooks/comet_benchmark.ipynb) | Benchmarks the full validation-and-write flow with baseline Spark and Apache DataFusion Comet. |

The query and Parquet notebooks use the `modeled.riesgo_agregado` catalog entry
and S3-backed storage. Their sample month and holder ID are set in the cells,
so adjust them to match the data you have loaded. Displayed elapsed times are
useful for exploring the access paths, but are not a controlled benchmark:
results depend on data size, cache state, and the environment.

The validation notebook calls the existing `jobs` validation engine directly
and configures a local Spark session with the Iceberg runtime jars. It requires
Java 17 or newer and network access to Maven the first time Spark downloads
those jars. Start the local catalog and S3 services first. Its call to
`run_formulas()` overwrites `iceberg_catalog.modeled.resultado_validaciones`; see
[Docker and S3 setup](docs/docker-setup.md) for setup details.

### Validation engine benchmark: Apache DataFusion Comet

The full validation workload was benchmarked with the default
`module-level.csv` (13 rules) using `run_formulas()`. Each measured run reads
the source Iceberg data, evaluates the rules, and waits for the overwrite of
`iceberg_catalog.modeled.resultado_validaciones` to complete. Each run produced 79
holder/fproceso result rows.

| Spark mode | Run 1 | Run 2 | Run 3 | Mean |
|---|---:|---:|---:|---:|
| Baseline | 22.781 s | 21.770 s | 21.530 s | 22.027 s |
| Comet 1.2.0 | 13.815 s | 14.958 s | 14.355 s | 14.376 s |

Comet reduced the mean runtime by **34.7%** (7.651 s), or about **1.53×**
faster, in this run. Timings are wall-clock duration of `run_formulas()` and
exclude session startup. One full run per mode was used as an unreported
warm-up before the three measured runs. Both modes used Spark 4.1.1 / Scala
2.13.17, `local[6]`, a 4 GiB driver heap, and 1 GiB off-heap memory; the
baseline also had off-heap enabled so the resource settings matched.

Comet was enabled with this config:

```bash
spark.plugins=org.apache.spark.CometPlugin
spark.comet.enabled=true
spark.comet.exec.enabled=true
spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=1g
```

The Spark image includes Comet, but it is disabled by default; these are 
benchmark-only settings. The optimization under test is Comet's native query 
execution and shuffle manager; off-heap memory is
held constant between modes rather than counted as a Comet-specific gain. See
[Docker and S3 setup](docs/docker-setup.md#docker-and-s3-setup) for the opt-in
Spark configuration.

To repeat the comparison, use `notebooks/comet_benchmark.ipynb` and
the temporary Compose override described in
[Docker and S3 setup](docs/docker-setup.md). Recreate the Spark service between
modes; the notebook retains each mode's timings in its kernel for a side-by-side
comparison. The benchmark did not require changing `.env`.

These measurements are specific to the local dataset and Docker environment;
data volume, object-store state, and host load affect the result.

The root project's optional `notebooks` extra provides the notebook
dependencies: `ipykernel`, `ipython`, `polars`, and `polars-iceberg`. From the
repository root, install them along with the workspace packages using:

```bash
uv sync --all-packages --extra notebooks
```

Configure the S3 credentials and endpoint before running the notebooks; see
[Docker and S3 setup](docs/docker-setup.md).

## 6. Cheat sheet

### 6.1 Installation

| Command | Purpose |
|---|---|
| `uv sync --all-packages` | Install all workspace packages and development tools. |
| `uv sync --all-packages --extra notebooks` | Also install notebook dependencies. |


### 6.2 Starting the service 

Complete serive is define in a docker compose

| Command | Purpose |
|---|---|
| `bin/start-docker-compose.sh` | Start the local SeaweedFS and API services. |
| `bin/create-s3-catalog.sh` | Create configured S3 bucket (only first time) |
| `bin/stop-docker-compose.sh` | Stop the local S3 service |

### 6.3 Running Spark jobs

With the workspace dependencies installed and the local Iceberg services
running, use `uv` to run ETL and validation jobs:

```bash
# Catalog
uv run --package jobs jobs sync_tables
uv run --package jobs jobs create-table riesgo_agregado --namespace exposed
uv run --package jobs jobs drop-table riesgo_agregado --namespace exposed
uv run --package jobs jobs truncate raw

# Data generation
uv run --package jobs jobs generate-fixed-width --entity 0049 --module I --records 5000000 --wrong-records 200 --seed 1
uv run --package jobs jobs generate-fixed-width --entity 2100 --module I --records 5000000 --wrong-records 200 --seed 100

# Ingestion & record-level validation
uv run --package jobs jobs ingest

# Validating staging tables (module-level)
uv run --package jobs jobs validate-modules

# Data updates
uv run --package jobs jobs merge riesgo_agregado --fproceso 202603 --seed 7
```

`validate-modules` takes no formula-file argument; it runs the packaged
`module-level.csv` rules.

These commands run Spark locally in the current environment. Configure the
Spark/Iceberg runtime and catalog settings for that environment before running
them.

`sync_tables` discovers definitions under `datamodel.tables` and creates any
missing catalog tables in the namespace matching each definition's package
(`raw`, `modeled`, or `exposed`). Existing tables are reported and skipped.

`--fproceso` is required when generating data for a table partitioned by fproceso.
The generation command supports `append`, `overwrite`, and `create` write modes
(`append` is the default).
The `merge` command generates 1,000 rows (including the default holder) and
merges them into the registered table using its business key.
`generate-fixed-width` builds CRG Module I records from the file-field
definition in `datamodel.files.crg.module_i` and writes them under the bucket's
`staging/` prefix. `--entity` supplies the DI000 entity code and `--module`
sets the module identifier. For example, `--entity 1234` and `--module I` produce
`staging/input/entidad/1234/modulo/i/`.
`--records` sets the count for each of DI001, DI002, and DI003, so every
`codigo_operacion` has one record of each type. The example generates 1,000,000
complete operation groups, plus the header and trailer. DIB01 remains opt-in
through the programmatic `detail_counts` option. When called programmatically
without count options, it generates one DI001/DI002/DI003 group by default. It
does not require a registered table; configure `ICEBERG_CATALOG_BUCKET` and the
Spark Connect/catalog settings for the environment.
`ingest` recursively discovers files under
`s3://lakehouse/staging/input/` by default, or accepts an optional source file,
local directory, or S3 prefix, and ingests each file separately into the
corresponding `DI00X` tables in the `raw` namespace using append mode. For
example, a narrower prefix is
`s3://lakehouse/staging/input/entidad/0049/modulo/i/`. Failed records are
excluded from those tables and written with a trailing `R`. Batch inputs are
processed in sorted path order. By default, paths below
`staging/input/` are mirrored below `staging/output/`; for example,
`s3://lakehouse/staging/input/entidad/0049/modulo/i/` maps to
`s3://lakehouse/staging/output/entidad/0049/modulo/i/`. Module I is currently
the only supported module. The legacy
`ingest-module-i <source>` command remains available as an alias.

### 6.4 Using REST endpoints

All FastAPI REST endpoints are available here: [API documentation](http://localhost:8000/docs) 

#### Catalog

| Operation | Purpose |
|---|---|
| `GET /catalog` | List tables currently present in the configured Iceberg catalog namespace. |
| `GET /catalog/definition?table_name=...` | Inspect schema, domains, partitions, and the estimated maximum record payload size in bytes. |

The reported record size sums the fixed-width type sizes and declared string
lengths, assuming ASCII text; it does not include serialization or
storage-format overhead. Variable-width string and binary columns need a
declared length for this estimate.

#### Queries

| Endpoint | Purpose |
|---|---|
| `GET /tables/query?table_name=...&filter_columns=...&values=...` | Query a table using comma-separated filter columns and corresponding values. `filter_columns` defaults to `holder_id`; `values` defaults to `ESO12600332`. |

### 6.5 Working with local S3 server

Start the local SeaweedFS and API containers, load host credentials and endpoint settings, and provision the catalog bucket:

```bash
source bin/env.sh

bin/start-docker-compose.sh
```

Inspect buckets and objects, or stop the local deployment:

```bash
aws s3 ls

# Stoping the service
bin/start-docker-compose.sh
```

### 6.6 Opencode

This repository includes a project-level OpenCode configuration in
`.opencode/opencode.json`. See the [OpenCode guide](docs/opencode.md) for its
context limits, automatic compaction settings, and how the project configuration
is applied.


