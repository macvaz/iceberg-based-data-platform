# Lakehouse architecture with random access

## Index

1. [Description](#1-description)
2. [Technologies](#2-technologies)
3. [Data architecture](#3-data-architecture)
4. [Docker and S3 setup](#4-docker-compose)
5. [Notebooks](#5-notebooks)
6. [Cheat sheet](#6-cheat-sheet)
7. [Performance](#7-performance)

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

Tables are authored as **YAML schemas** and loaded into runtime
[`TableDefinition`s](packages/commons/src/commons/datamodel/definitions.py),
which capture column names and types, nullability, allowed domains and ranges,
business keys, partition columns, and other table properties. The API uses
definitions to expose table data with random access. Spark uses the
same definitions to drive the following reusable jobs, keeping table-specific
rules in the data model instead of duplicating them in individual operations:

* **Synthetic data generation:** Builds Apache Spark dataframes with the declared
  schema and generates values from column types, domains, and constraints.
  Business-key metadata guides generation of suitable key values, while the
  table definition's partition columns are applied when creating the Iceberg
  table. Generated rows can initialize, append to, or overwrite that table.
* **Metadata-driven update patterns:** Constructs Iceberg `MERGE` operations from the
  table's columns and business key. Matching keys update the corresponding
  non-key columns; new keys are inserted. The merge logic is shared, so table
  definitions provide the table-specific details rather than hand-written
  merge statements for each table.
* **Table cataloguing (DDL):** Creates Iceberg namespaces and tables using schemas
  and partitioning derived from the registered definitions, and supports
  dropping catalog tables. The catalog remains the source of table locations
  and metadata used by Spark and the query API.
* **Input validation:** Evaluates business validation expressions supplied in a
  domain-specific [`formula language`](packages/jobs/src/jobs/validations/formulas/module-level.csv).
  Those formulas are translated into Spark columnar expressions executed in a distributed manner. 

[`Docker Compose`](docker/compose.yaml) provides a local environment for the
architecture, bringing up SeaweedFS for **S3-compatible storage**, the **Iceberg REST
catalog**, an Apache **Spark engine** and the random-access **query API**. Separate Dockerfiles build the query API and Spark images.


### 1.1 Project layout

Application code is written in **Python**, with table schemas in **YAML**, and
organized as a **monorepo** with four distribution packages. `uv` is the selected
project-management tool.

The main source code, tests, and project configuration are organized as follows:

```bash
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
| PyYAML | 6.0.4 | Loading YAML data-model schemas |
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

### 3.1 Data zones in S3

SeaweedFS uses the `ICEBERG_CATALOG_BUCKET` setting from `.env` as the shared
lakehouse bucket. In the current environment, that bucket is `lakehouse`. The
Iceberg warehouse contains the registered tables below; each table is identified
by its `namespace.table_name`:

```bash
s3://lakehouse/
├── iceberg/        # Iceberg tables
│   ├── exposed/
│   │   └── operaciones_titular/
│   └── raw/
│       ├── di001/
│       ├── di002/
│       └── di003/
├── staging/
│   ├── input/<YYYYMMDD>/E<ENTITY>-MODULE<MODULE_ID>-S<SUBMISSIION_ID>.txt
│   ├── temp/
│   │   ├── <YYYYMMDD>/
│   │   │   ├── declaraciones.parquet
│   │   │   └── declaraciones_invalidas.parquet
│   │   └── entity/<entity>/module/<module>/record-level-validations/
│   ├── tmp/<YYYYMMDD>/
│   │   └── validaciones_modulo.parquet
│   └── output/
└── lab/
```

The supported catalog tables are `exposed.operaciones_titular`,
`raw.di001`, `raw.di002`, and `raw.di003`.
The Iceberg warehouse is rooted at `s3://lakehouse/iceberg/`; `staging/` holds
ingestion files, prepared declaration datasets, and validation outputs, while
`lab/` holds temporary experimental and benchmark data. Neither prefix contains
catalog-managed tables.

Lifecycle policies should apply only to `landing/` and `archive/`. Do not expire active Iceberg metadata or data files; use Iceberg snapshot expiration and orphan-file maintenance instead.

### 3.2 Data pipelines

The zones are storage and curation boundaries for both Iceberg tables and files
(modules). For each date, the `declarations` command reads source files from
`staging/input/<YYYYMMDD>/`, extracts their declared fields, and writes
`staging/temp/<YYYYMMDD>/declaraciones.parquet`. It also writes
`declaraciones_invalidas.parquet` beside it, listing entity/module pairs whose
records violate the module's required order. Ingestion reads the prepared
declarations, writes valid records to `raw`, and preserves rejected lines
without modification under
`staging/temp/entity/<entity>/module/<module>/record-level-validations/`.
Module-level validation results are stored in the overwritten Parquet dataset at
`staging/tmp/<YYYYMMDD>/validaciones_modulo.parquet`. Consolidation runs the
module-level rules itself, overwrites that dataset, and writes operation/holder
risk to `exposed.operaciones_titular` without filtering operations that have
validation failures. If an operation has no matching DI002/DI003 holder record,
it is represented by one row with a null holder and intervention and zero risk.
`staging/temp/` holds prepared declaration datasets and original record-level
rejection lines; `staging/tmp/<YYYYMMDD>/` holds that date's module-level
validation-results Parquet dataset.

```mermaid
    flowchart TB
    subgraph Staging["STAGING"]
        Input["input/<br/>Input files from entities"]
        Declarations["temp/YYYYMMDD/<br/>declaraciones.parquet"]
        InvalidDeclarations["temp/YYYYMMDD/<br/>declaraciones_invalidas.parquet<br/>(unordered entity/module pairs)"]
        RecordErrors["temp/entity/.../record-level-validations/<br/>Original rejected lines"]
        ModuleValidation["tmp/YYYYMMDD/<br/>validaciones_modulo.parquet"]
        RiskReports["reports/<br/>Computed risk reports"]
    end

    Prepare(("Declaration ETL"))
    Ingest(("Ingestion<br/> ETL"))

    subgraph Raw["RAW · Iceberg"]
        DI["di001 <br />di002 <br /> di003"]
    end

    Consolidate(("Consolidation <br>ETL"))

    subgraph Exposed["EXPOSED · Iceberg"]
        Detailed["operaciones_titular"]
    end

    Reports(("Reports<br/>ETL"))

    Input --> Prepare
    Prepare --> Declarations
    Prepare --> InvalidDeclarations
    Declarations --> Ingest
    Ingest -->|"record-level validation errors"| RecordErrors
    Ingest -->|"valid records"| DI
    DI --> Consolidate
    Consolidate -->|"module-level validation results"| ModuleValidation
    Consolidate -->|"Write operation data"| Detailed
    Detailed --> Reports
    Reports --> RiskReports
```

### 3.3 Metadata-driven definitions

Packaged YAML schemas are the source of truth for registered Iceberg tables and
fixed-width file modules. Shared loaders convert them into typed metadata
definitions that reusable tools can consume, keeping schemas and record layouts
out of operation-specific code.

A table schema becomes a `TableDefinition`: it describes the table's columns,
types and domains, business key, and partitioning. Spark ETL tools use table
definitions for schema-driven data generation and table creation; the API uses
them for table discovery and query validation.

For example, this excerpt from `operaciones_titular` declares its business key,
fproceso partition, and column metadata. Holder and intervention are nullable so
operations without holder records can still be represented:

```yaml
name: operaciones_titular
description: Validated CIR operation/holder risk.
business_key: [codigo_titular, fproceso, codigo_operacion, entidad]
partition_columns: [fproceso]
records_per_business_key: 6
columns:
  - {name: fproceso, type: int32, description: Reporting period., min_value: 201001, max_value: 209912}
  - {name: codigo_titular, type: string, nullable: true, length: 11, domain_expr: ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN}
  - {name: codigo_operacion, type: string, length: 60}
  - {name: entidad, type: string}
  - {name: fecha_hora, type: {kind: timestamp, unit: us, timezone: UTC}}
  - {name: tipo_producto, type: string, length: 3, domain: TIPO_DE_PRODUCTO_VALORES}
  - {name: naturaleza_intervencion, type: string, nullable: true, length: 3, domain: NATURALEZA_INTERVENCION_VALORES}
```

See the complete [`operaciones_titular` YAML schema](packages/datamodel/src/datamodel/tables/exposed/operaciones_titular.yaml)
for all columns and domain references.

The **table registry** discovers packaged YAML files automatically; no Python table module
or manual registration is needed. Consumers use the existing registry API:

```python
from datamodel.tables.registry import get_table_definition, list_table_definitions

table = get_table_definition("operaciones_titular")
tables = list_table_definitions()
```

Fixed-width modules have a separate registry: **module registry**.
`ModuleDefinition` describes the physical file layout: fields, record types,
and their order. The registry discovers packaged module YAML files and resolves
each module by its YAML filename stem; it is distinct from the Iceberg table
registry:

```python
from datamodel.modules.registry import get_module_definition, list_module_definitions

module = get_module_definition("module_i")
modules = list_module_definitions()
```

For a complete module schema and examples of using it to generate table
definitions from file records, see the [CRG Module I YAML](packages/datamodel/src/datamodel/modules/crg/module_i.yaml)
and the [`from_module_to_tables` notebook](notebooks/from_module_to_tables.ipynb).

#### Metadata-driven processes

For both, table and modules, registration makes the declared schema and constraints available
to reusable tooling rather than embedding specific assumptions in each operation.

These metadata definitions support generic processes such as:

* **Fixed-width ingestion** that parses records from declared field positions,
  formats, and record types.
* **Data generators** that create schema-valid records using column domains and
  business keys.
* **Catalog management** for table-creation statements and
  schema operations from column and partition metadata, as well as maintenance
  operations such as file compaction.
* **SQL-based update commands** that use declared business keys and column metadata
  to build consistent updates or merges.
* **Formula engines** for validating regulatory financial reporting.

### 3.4 Application components and interfaces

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


## 4. Docker compose

The Compose file provides four services. Their host-accessible endpoints (or
the way to access them, for services without an HTTP API) are:

| Docker service | Purpose | Local endpoints |
|---|---|---|
| `query-api` | Catalog discovery and Iceberg query API | [API docs](http://localhost:8000/docs) |
| `iceberg-catalog` | Apache Iceberg REST catalog | [Iceberg REST API](http://localhost:8181/v1/config) |
| `seaweedfs` | S3-compatible object storage and management interfaces | [S3 UI](http://localhost:8888) |
| `spark` | Spark Connect server configured for the Iceberg REST catalog and SeaweedFS | [Spark UI](http://localhost:4040) |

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

The query and Parquet notebooks use the `exposed.operaciones_titular` catalog entry
and S3-backed storage. Their sample month and holder ID are set in the cells,
so adjust them to match the data you have loaded. Displayed elapsed times are
useful for exploring the access paths, but results depend on data size, cache
state, and the environment.

The validation notebook calls the existing `jobs` validation engine directly
and configures a local Spark session with the Iceberg runtime jars. It requires
Java 17 or newer and network access to Maven the first time Spark downloads
those jars. Start the local catalog and S3 services first. Its call to
`run_formulas()` overwrites the Parquet dataset at
`s3a://<ICEBERG_CATALOG_BUCKET>/staging/tmp/<YYYYMMDD>/validaciones_modulo.parquet`; see
[Docker and S3 setup](docs/docker-setup.md) for setup details.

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

Every Spark job command prints a final `Execution time: 2m 12.34s` line,
including failed runs. This is wall-clock time for command execution, including
Spark session startup, but excluding `uv` setup and Python import time.

```bash
# Catalog
uv run --package jobs jobs sync_tables
uv run --package jobs jobs drop-tables <namespace> 
uv run --package jobs jobs drop-table <table> --namespace <namespace>
uv run --package jobs jobs truncate <namespace>

# Generate module I mocked fixed-width files for sequential entity IDs
# bin/generate-data.sh 6 1000000 1000 20260910
bin/generate-data.sh <number_of_files> <valid_records> <wrong_records> <YYYYMMDD>

# Extract declarations and identify files with records out of order
uv run --package jobs jobs declarations --date <YYYYMMDD>

# Raw ingestion & record-level validation
uv run --package jobs jobs ingest --date <YYYYMMDD>

# Consolidates operations in raw into exposed.operaciones_titular
uv run --package jobs consolidate --date <YYYYMMDD>

# Write detailed or risk-dimension-aggregated holder reports to staging/reports/
uv run --package jobs reports <fproceso> <codigo_titular> detailed
uv run --package jobs reports <fproceso> <codigo_titular> aggregated
```

The script assigns entity IDs starting at `0001` and runs up to six generators
at a time; additional files wait for a job to finish. `valid_records` maps to
the generator's `--records` option (complete operation groups), and
`wrong_records` is the number of unmatched records generated per record type.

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

#### Reports

| Endpoint | Purpose |
|---|---|
| `GET /reports?titular=...&fproceso=...&type=detailed` | Return all operation rows for the holder and reporting period. |
| `GET /reports?titular=...&fproceso=...&type=aggregated` | Sum the eight risk amount columns grouped by holder, period, and risk dimensions. |

The report response includes the selected columns, rows, execution time, and
row/column counts. The `type` parameter accepts `detailed` or `aggregated`.
`titular` defaults to `ESO12600332` and `fproceso` defaults to `202609`.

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

## 7. Performance

### Test machine

The benchmarks were run on a laptop with the following hardware:

| Component | Specification |
|---|---|
| CPU | 11th Gen Intel Core i5-1135G7, 4 cores / 8 threads, 2.40 GHz base frequency (up to 4.20 GHz) |
| Memory | 16 GB RAM |
| Disk | 512 GB Micron 2210 NVMe SSD (476.9 GiB reported capacity) |

Benchmark timings are specific to this machine and the local Docker/Spark
configuration; CPU load, available memory, and storage activity can affect
results.

Recorded execution times for a Module I run generating **30.000.000 records (2x3x5M)**, ingesting them and consolidating operations:

| Operation | Execution time |
|---|---:|
| Generate fixed-width input for entity `0049` | 2m 36.04s |
| Generate fixed-width input for entity `2100` | 2m 27.45s |
| Ingest both inputs | 4m 42.69s |
| Consolidate operations | 5m 21.90s |
| Write detailed report for `ESO12600332`, period `202609` | 0m 03.85s |
| **Total execution time** | **15m 11.93s** |



