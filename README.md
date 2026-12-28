# Lakehouse architecture with random access

## Index

1. [Description](#1-description)
2. [Technologies](#2-technologies)
3. [Data architecture](#3-data-architecture)
4. [Docker architecture](#4-docker-architecture)
5. [Notebooks](#5-notebooks)
6. [Cheat sheet](#6-cheat-sheet)
7. [Performance](#7-performance)

## 1. Description

This project explores a **lakehouse architecture** on top of Apache Iceberg as 
single solution for both batch oriented ETLs and user-facing low-latency random 
access queries. There is no additional relational database for serving user-facing 
low-latency data.

This Iceberg-based data platform supports metadata-driven access and mutation 
through two distinct paths:

* **Random-access reads:** A DuckDB-backed FastAPI query service serves infrequent,
  low-concurrency queries for user-facing applications. 
* **Batch-oriented processing:** PySpark jobs use registered table metadata to
  manage Iceberg tables and business validations. 

Tables are defined as **YAML schemas** and loaded into runtime
[`TableDefinition`s](packages/commons/src/commons/datamodel/definitions.py),
which capture column names and types, nullability, allowed domains and ranges,
business keys, partition columns, and other table properties. 

Spark uses the same definitions to drive the following reusable jobs, keeping table-specific
rules in the data model instead of duplicating them in individual operations:

* **Synthetic data generation:** Builds Apache Spark dataframes with the declared
  schema and generates values from column types, domains, and constraints.
* **Metadata-driven write patterns:** Constructs Iceberg `MERGE` operations from the
  table's columns and business key. The merge logic is shared, so table
  definitions provide the table-specific details rather than hand-written
  merge statements for each table.
* **Table cataloguing (DDL):** Creates Iceberg namespaces and tables using schemas
  and partitioning derived from the registered definitions, and supports
  dropping catalog tables.
* **Input validation:** Evaluates business validation expressions supplied in a
  domain-specific [`formula language`](packages/jobs/src/jobs/validations/formulas/module-level.csv).
  Those formulas are translated into Spark columnar expressions executed in a distributed manner. 

[`Docker Compose`](docker/compose.yml) provides a local environment for the
architecture, bringing up SeaweedFS for **S3-compatible storage**, the **Iceberg REST
catalog**, an Apache **Spark engine** and the random-access **query API**.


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
│   ├── compose.yml
│   ├── query-api/
│   │   ├── Dockerfile           # Query API image
│   ├── spark/
│   │   ├── Dockerfile           # Spark submit image
│   │   └── spark-defaults.conf
│   └── s3.json                  # SeaweedFS S3 configuration
├── docs/                        # Architecture, setup, and usage guides
├── fixtures/                    # Sample module files and expected results from ETLs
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

In this environment, only bucket is used: `lakehouse`.

```bash
s3://lakehouse/
├── iceberg/        # Iceberg tables
│   ├── exposed/
│   │   ├── operaciones_titular/
│   │   └── titulares/
│   └── raw/
│       ├── di001/
│       ├── di002/
│       ├── di003/
|       └── gtr21/
├── staging/
│   ├── input/<YYYYMMDD>/
│   │       └── E<entity_id>-MODULE<module_id>-S<submission_id>.txt
│   ├── output/
│   ├── temp/<YYYYMMDD>/<APP>/<MODULE>/
│   │       ├── declaraciones.parquet
│   │       ├── declaraciones_invalidas.parquet
│   │       └── validaciones_modulos.parquet
│   └── reports/
└── lab/
```

The Iceberg warehouse contains the registered tables; each table is identified by its `namespace.table_name` as follows:

| Namespace | Table | S3 location | Description |
|---|---|---|---|
| `raw` | `di001` | `iceberg/raw/di001/` | Declared operation-level risk records. |
| `raw` | `di002` | `iceberg/raw/di002/` | Direct-risk holder records. |
| `raw` | `di003` | `iceberg/raw/di003/` | Indirect-risk holder records. |
| `exposed` | `operaciones_titular` | `iceberg/exposed/operaciones_titular/` | Consolidated operation/holder risk, with one row per holder or a null-holder row when no holder record exists. |

`staging/` zone stores files, not table. The main folders within this area are:

| Folder | Format | Purpose |
|---|---|---|
| `input/` | Flat file | Incoming declaration files, organized by date. |
| `output/` | Flat file | Output files produced by jobs for downstream use. |
| `temp/` | Parquet | Intermediate temporary files generated by the Spark jobs. |
| `reports/` | Parquet | Generated risk reports. |

`lab/` stores experimental results normally generated from the Jupyter notebooks.

### 3.2 Batch data pipelines

Batch processing rely on **4 main Spark ETLs** that incrementaly validate, parse, transform and consolidate information into Iceberg datamart (exposed.operaciones_titular). 

The high-level data flows are the following:

```mermaid
    flowchart LR
    subgraph Staging["STAGING"]
        Input["input/ <br/><br/> flat files "]
        Temp["temp/ <br/><br/> parquet"]
        Output["output/ <br/><br/> flat files"]
        ReportFiles["reports/ <br/><br/> parquet"]
    end

    subgraph CollectionIngestion["MODULE-BASED ETLs"]
        Collect(("1. Collection<br/>ETL"))
        Ingest(("2. Ingestion<br/>ETL"))
    end
    style CollectionIngestion fill:transparent

    subgraph Raw["RAW · Iceberg"]
        DI["- di001 <br /> - di002 <br /> - di003 <br/> - gtr21"]
    end

    Consolidate(("3. Consolidation <br>ETL"))

    subgraph Exposed["EXPOSED · Iceberg"]
        direction TB
        Detailed["<div style='text-align: left'>- operaciones_<br/>titular<br/>- titulares</div>"]
    end

    ReportETL(("4. Reports<br/>ETL"))

    Input -->|"source files"| Collect
    Collect -->|"declarations"| Temp
    Temp -->|"valid declarations"| Ingest
    Ingest -->|"valid records"| DI
    Ingest -->|"output files"| Output
    Ingest -->|"L1 validations"| Temp
    DI -->|"valid records"| Consolidate
    Consolidate -->|"L2 validations"| Temp
    Consolidate -->|"valid operations"| Detailed
    Detailed -->|"operations"| ReportETL
    ReportETL -->|"reports"| ReportFiles
```

| ETL process | Description |
|---|---|
| 1. Collection | Reads fixed-width source files, extracts declaration fields to Parquet, and flags wrong declarations. |
| 2. Ingestion | Parses valid declarations, applies record-level checks, and writes valid records to the structured RAW Iceberg tables. |
| 3. Consolidation | Validates coherence intra and inter modules. Combines RAW records into operations, then merges valid operations into the EXPOSED Iceberg table. |
| 4. Reports | Reads holder-level operations from EXPOSED and writes detailed or aggregated holder reports as Parquet. |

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

See the complete [`operaciones_titular` YAML schema](packages/datamodel/src/datamodel/tables/exposed/operaciones_titular.yml)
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
definitions from file records, see the [CRG Module I YAML](packages/datamodel/src/datamodel/modules/crg/module_i.yml)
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

Consolidation is available only through the `jobs consolidate` subcommand.

#### Module raw-table mapping

Each module YAML declares `module.raw_tables`, mapping detail record types to
registered raw table names. Both ingestion and its pre-load cleanup use this
mapping, without inferring table names from the application or record type.
For example, `packages/datamodel/src/datamodel/modules/gtr/module_a1.yml` declares:

```yaml
module:
  raw_tables:
    '21': gtr21
```

#### Module-driven datamart consolidation

The selected module's YAML declares which consolidation plugins run and which
datamarts they populate. `Modulo_I` declares the `operaciones_titular` plugin in
`packages/datamodel/src/datamodel/modules/crg/module_i.yml`:

```yaml
module:
  consolidations:
    - plugin: operaciones_titular
      target:
        namespace: exposed
        table: operaciones_titular
```

`jobs consolidate --date 20260910 --module Modulo_I` resolves this configuration,
reads the module's declared raw tables, runs its validations, and writes to
`exposed.operaciones_titular`. `--source-namespace` changes the namespace used for
both transformation and validation inputs; `--target-namespace` overrides the
configured destination namespaces. The date identifies staged validation output;
it does not filter the raw tables, which retain the ingestion-selected scope.
Modules without consolidation entries (currently `Modulo_A1`) are rejected
before Spark starts rather than falling back to Modulo I's transformation.

To add a datamart:

1. Declare its table schema, business key, and partition columns under
   `packages/datamodel/src/datamodel/tables/<namespace>/`.
2. Implement a plugin named after the table under
   `packages/jobs/src/jobs/consolidation/plugins/` and register it in
   `packages/jobs/src/jobs/consolidation/registry.py`.
3. Add a `module.consolidations` entry to each input module that should run it.

Plugins implement `build(context)` and declare their `required_record_types`.
They read inputs with `context.source(record_type)` and return a
`ConsolidationResult(rows, replace_keys)`; only the shared runner writes Iceberg
tables. Replacement keys must include rejected source groups so reruns remove
stale datamart rows. The `operaciones_titular` plugin preserves the existing
operation/holder aggregation and complete-operation replacement behavior.

A module can declare multiple consolidations. Plugin IDs, source requirements,
and destinations are checked before execution. Each datamart uses the shared
writer independently; the job is not a cross-datamart transaction.

### 3.4 Local test fixtures

The root-level [`fixtures/`](fixtures/) folder contains small, reproducible
datasets for the jobs unit tests. It mirrors the pipeline stages using local
files rather than S3 objects or Iceberg tables:

```bash
fixtures/
├── README.md
├── modules/                             # Fixed-width module inputs
│   ├── CRG/
│   │   └── 20261224/
│   │       └── E0049-MODULEI-S7.txt
│   └── GTR/
│       └── 20261224/
│           └── E0049-MODULEA1-S7.txt
├── tmp/                                 # Expected collection outputs
│   └── 20261224/
│       ├── CRG/
│       │   └── Modulo_I/
│       │       ├── declaraciones.parquet
│       │       └── declaraciones_invalidas.parquet
│       └── GTR/
│           └── Modulo_A1/
│               ├── declaraciones.parquet
│               └── declaraciones_invalidas.parquet
├── raw/                                 # Expected ingestion outputs
│   ├── di001.parquet
│   ├── di002.parquet
│   ├── di003.parquet
│   └── gtr21.parquet
└── exposed/                             # Expected consolidation output
    └── operaciones_titular.parquet
```

The exposed fixture also serves as input to report tests; there are no separate
report fixtures. Each `.parquet` entry is a single file, not an Iceberg table.

Tests compare schemas and complete row contents against the stored Parquet
files without depending on row order. They use a local Spark session and
temporary output directories, so no Docker services, S3, or database is needed.
Run them from the project root:

```bash
uv run --package jobs pytest packages/jobs/tests -q
```

See [`fixtures/README.md`](fixtures/README.md) for the detailed layout and fixed
timestamp used in exposed-output comparisons.

## 4. Docker architecture

This section describes how the platform components interact and how to run the
local services used by the API, Spark jobs, and notebooks.

### 4.1 Application containers

Spark handles batch processing, including writing into Iceberg table. The FastAPI query
service uses DuckDB for infrequent, low-concurrency random reads with filtering
and projection pushdown. 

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
        SparkService -->|"writes Iceberg files / <br/> compacts table files"| SeaweedFS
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

Spark writes Iceberg data files to SeaweedFS and commits table metadata to the
Iceberg REST catalog. The catalog resolves registered names, locations,
schemas, and snapshots. The API discovers registered definitions and uses
DuckDB to query table data from S3.

### 4.2 Local environment

The Compose file runs the four platform services below. Their local endpoints
are available from the host machine:

| Docker service | Purpose | Local endpoints |
|---|---|---|
| `query-api` | Catalog discovery and Iceberg query API | [API docs](http://localhost:8000/docs) |
| `iceberg-catalog` | Apache Iceberg REST catalog | [Iceberg REST API](http://localhost:8181/v1/config) |
| `seaweedfs` | S3-compatible object storage and management interfaces | [S3 UI](http://localhost:8888) |
| `spark` | Spark Connect server configured for the Iceberg REST catalog and SeaweedFS | [Spark UI](http://localhost:4040) |

Compose reads the `.env` file for SeaweedFS credentials and the catalog bucket
configuration. The example credentials in the repository are intended for
local development.

Build and start the services the first time, or start them again without
rebuilding:

| Command | Purpose |
|---|---|
| `bin/start-docker-compose.sh --build` | Build the docker images and start docker compose (use it the first time). |
| `bin/start-docker-compose.sh` | Start docker compose without building images. |

See [Docker and S3 setup](docs/docker-setup.md) for details on configuring
environment variables, starting the services, and provisioning the bucket.

## 5. Notebooks

| Notebook | What it covers |
|---|---|
| [`iceberg_engine_benchmark.ipynb`](notebooks/iceberg_engine_benchmark.ipynb) | Benchmarks DuckDB reads of the current Iceberg table and inspects its query profile. |
| [`analysis_on_ordered_datasets.ipynb`](notebooks/analysis_on_ordered_datasets.ipynb) | Uses Spark Connect to export `operaciones_titular` from Iceberg as unordered, ordered, and randomly shuffled Parquet datasets, then compares DuckDB lookup timings, result consistency, and query I/O metrics. |
| [`spark_proceses.ipynb`](notebooks/spark_proceses.ipynb) | Checks declarations and demonstrates Spark queries for raw tables, validation results, operations, and reports. |
| [`comet_benchmark.ipynb`](notebooks/comet_benchmark.ipynb) | Benchmarks the validation workload with baseline Spark and Apache DataFusion Comet. |

The ordered-dataset analysis requires the local Spark Connect and Iceberg services to be running and the lab bucket to be configured. Spark writes the datasets under `s3a://<ICEBERG_CATALOG_BUCKET>/lab/parquet/`; DuckDB reads those same Parquet files for the benchmarks.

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

Every Spark job command tracks the execution time.

```bash
# Catalog
uv run --package jobs jobs sync_tables
uv run --package jobs jobs drop-tables <namespace> 
uv run --package jobs jobs drop-table <table> --namespace <namespace>
uv run --package jobs jobs truncate <namespace>

# Generate mocked fixed-width files for sequential entity IDs
# bin/generate-data.sh Modulo_I 6 1000000 1000 20260910
# bin/generate-data.sh Modulo_A1 6 1000000 1000 20260910
bin/generate-data.sh <module_id> <number_of_files> <valid_records> <wrong_records> <YYYYMMDD>

# Collect declarations and convert to parquet
# uv run --package jobs jobs collect --date 20260910 --module Modulo_I
# uv run --package jobs jobs collect --date 20260910 --module Modulo_A1
uv run --package jobs jobs collect --date <YYYYMMDD> --module <MODULE>

# Raw ingestion & record-level validation
# Empties only the selected module's raw tables; other modules are unchanged.
# uv run --package jobs jobs ingest --date 20260910 --module Modulo_I
# uv run --package jobs jobs ingest --date 20260910 --module Modulo_A1
uv run --package jobs jobs ingest --date <YYYYMMDD> --module <MODULE>

# Consolidates raw tables into datamarts
# uv run --package jobs jobs consolidate --date 20260910 --module Modulo_I
uv run --package jobs jobs consolidate --date <YYYYMMDD> --module <MODULE>

# Write detailed or risk-dimension-aggregated holder reports to staging/reports/
# uv run --package jobs reports 20260910 ES00000001V detailed
uv run --package jobs reports <fproceso> <codigo_titular> detailed
uv run --package jobs reports <fproceso> <codigo_titular> aggregated
```

### 6.4 Query API endpoints

All FastAPI REST endpoints are available here: [API documentation](http://localhost:8000/docs) 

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

Only 6 (out of 8) threads were used in the spark jobs to avoid resource exhaustion.

### Genaring mock data

A description of the mock data used in this benchmark is the following:

| Feature | Unit |
|---|---:|
| Execution time | 2m 27.32s |
| Number of entities | 6 |
| Total number of records | 18.000.000 (6x3x1M) |
| Disk space| 9 GBs |

### Runing Spark-based ETLs

The observed execution time of the different ETLs are:

| ETL process | Execution time |
|---|---:|
| Collection ETL | 2m 21.47s |
| Ingestion ETL | 2m 50.99s |
| Consolidation ETL | 3m 18.52s |
| Reports ETL `ESO12600332`, period `202609` | 0m 03.85s |
| **Total execution time** | **8m 34.83s** |



