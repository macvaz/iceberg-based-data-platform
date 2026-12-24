# Docker and S3 setup

Start the local environment and provision the shared lakehouse bucket:

```bash
docker compose -f docker/compose.yaml --env-file .env up -d --build
./bin/create-s3-catalog.sh
```

The Compose project starts SeaweedFS, the Apache Iceberg REST fixture (pinned to 1.10.1, the latest published versioned image), the catalog/query API, and an idle Spark container for `spark-submit` ETL workflows. Compose does not create S3 buckets; use the host-side script to create or verify the shared lakehouse bucket.

The Spark Connect server uses `SPARK_LOCAL_CORES` from `.env` and defaults to a 4 GiB driver heap. Set `SPARK_DRIVER_MEMORY` in `.env` (for example, `SPARK_DRIVER_MEMORY=6g`) to override it; rebuild/recreate the Spark service after changing the value.

See [Apache DataFusion Comet benchmark](comet-benchmark.md) for the validation
benchmark results and methodology.

Open a Spark SQL session and check that the REST catalog is reachable:

```bash
docker compose -f docker/compose.yaml exec spark /opt/spark/bin/spark-sql
```

At the `spark-sql` prompt, the `iceberg_catalog` catalog is available, for example:

```sql
SHOW NAMESPACES IN iceberg_catalog;
```

Run a packaged job directly with Spark, using `SPARK_LOCAL_CORES` from `.env`:

```bash
docker compose -f docker/compose.yaml exec spark sh -c \
  'exec /opt/spark/bin/spark-submit --master "local[$SPARK_LOCAL_CORES]" /app/packages/jobs/src/jobs/cli.py create-table operaciones_titular --namespace exposed'
```

The Spark image includes Apache DataFusion Comet 1.2.0 for Spark 4.1 / Scala 2.13, but Comet is disabled by default. To benchmark the Spark Connect validation workload without changing `.env`, create a temporary Compose override:

```bash
cat >/tmp/spark-benchmark.yaml <<'YAML'
services:
  spark:
    environment:
      SPARK_LOCAL_CORES: "6"
      SPARK_DRIVER_MEMORY: 4g
      SPARK_BENCHMARK_MODE: baseline
YAML
```

Start the baseline server with the override, then run the setup cell in
`notebooks/comet_benchmark.ipynb`. The notebook detects the connected
server mode; no notebook edits are needed:

```bash
docker compose -f docker/compose.yaml --env-file .env \
  -f /tmp/spark-benchmark.yaml up -d --force-recreate spark
```

For the Comet run, change `SPARK_BENCHMARK_MODE` in the temporary override to
`comet` and recreate Spark with the same command. Then rerun the notebook setup
cell and benchmark cell. Both benchmark modes use 1 GiB off-heap memory;
`default` (or an unset variable) leaves the normal Spark configuration
unchanged. The notebook detects the mode from Spark Connect, checks the Comet
plugin and benchmark settings, performs a warm-up and measured runs, and keeps
both summaries available for comparison in the same notebook kernel.

For normal validation runs, use `baseline` rather than `comet` if a job fails
with a Comet native memory error such as
`Additional allocation failed for ExternalSorterMerge`. The module-level
validation includes joins and aggregation that can hit this native sort-merge
memory limit. The validation workload completed successfully in baseline mode
in this setup. Spark settings are fixed when the Connect server starts, so
recreate the server with the baseline override above before rerunning:

```bash
docker compose -f docker/compose.yaml --env-file .env \
  -f /tmp/spark-benchmark.yaml up -d --force-recreate spark
uv run --package jobs jobs validate-modules
```

Check `.env` when selecting the mode: an explicit
`SPARK_BENCHMARK_MODE=comet` enables Comet even though the default mode does
not. The baseline mode disables Comet and uses Spark's regular execution path.

For `spark-submit` jobs, the equivalent Comet settings are:

```text
spark.plugins=org.apache.spark.CometPlugin
spark.comet.enabled=true
spark.comet.exec.enabled=true
spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager
```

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
AWS_ACCESS_KEY_ID=<admin-access-key>
AWS_SECRET_ACCESS_KEY=<admin-secret-key>
AWS_REGION=us-east-1
AWS_ENDPOINT_URL_S3=http://127.0.0.1:8333
ICEBERG_CATALOG_BUCKET=lakehouse
SEAWEEDFS_S3_READONLY_ACCESS_KEY=<read-only-access-key>
SEAWEEDFS_S3_READONLY_SECRET_KEY=<read-only-secret-key>
```

| Variable | Required | Description |
|---|---:|---|
| `AWS_ACCESS_KEY_ID` | Yes | Admin access key used by S3-compatible clients. |
| `AWS_SECRET_ACCESS_KEY` | Yes | Admin secret key used by S3-compatible clients. |
| `AWS_REGION` | No | AWS region name exposed to S3-compatible clients. |
| `AWS_ENDPOINT_URL_S3` | No | S3-compatible endpoint used by host tools. |
| `ICEBERG_CATALOG_BUCKET` | Yes | Shared bucket for Iceberg (`iceberg/`) and staging (`staging/`) objects. |
| `SPARK_DRIVER_MEMORY` | No | Spark Connect driver heap; defaults to `4g`. |
| `SPARK_LOCAL_CORES` | Yes | Number of local Spark worker cores; use `6` for the documented benchmark. |
| `SPARK_BENCHMARK_MODE` | No | `default` (normal configuration), `baseline` (Comet disabled with benchmark off-heap memory), or `comet` (Comet enabled with the same off-heap memory). |
| `ICEBERG_CATALOG_NAMESPACE` | No | API catalog namespace; defaults to `modeled`. |
| `ICEBERG_CATALOG_URI` | No | Iceberg REST catalog URL. Compose uses `http://iceberg-catalog:8181`; host-side Python code defaults to `http://127.0.0.1:8181`. |
| `ICEBERG_WAREHOUSE` | No | Iceberg warehouse; defaults to `s3://${ICEBERG_CATALOG_BUCKET:-lakehouse}/iceberg`. |
| `SEAWEEDFS_S3_READONLY_ACCESS_KEY` | Yes | Access key for the read-only SeaweedFS S3 identity. |
| `SEAWEEDFS_S3_READONLY_SECRET_KEY` | Yes | Secret key for the read-only SeaweedFS S3 identity. |

`/health` reports service health.

## S3 object store server

SeaweedFS provides the S3-compatible object-store endpoint:

- S3 endpoint: `http://127.0.0.1:8333`
- Master: `http://127.0.0.1:9333`
- Filer: `http://127.0.0.1:8888`
- Storage volume: `seaweedfs-data`

Containers access SeaweedFS through `http://seaweedfs:8333`. Registered Iceberg tables are resolved through the REST catalog and backed by data in SeaweedFS. An Iceberg table is not exposed by the API unless it is registered and has a `TableDefinition` supported by this application.

DuckDB reads tables by namespace and name through its attached Iceberg REST catalog, using the configured S3 credentials directly.

The Spark `iceberg_catalog` catalog uses `http://iceberg-catalog:8181` and the `s3://lakehouse/iceberg` warehouse. Spark receives the AWS-compatible credentials and region from `.env`; its Iceberg S3 client uses SeaweedFS with path-style access enabled.

## Bucket and identities

Create or verify the shared lakehouse bucket from the host without starting an AWS CLI container:

```bash
./bin/create-s3-catalog.sh
```

The script reads the bucket name from `ICEBERG_CATALOG_BUCKET` and fails if required S3 settings are missing; it does not contain a bucket-name fallback. It also reads the endpoint and region from `.env`. Iceberg table metadata and data are stored under `s3://${ICEBERG_CATALOG_BUCKET}/iceberg/`, while the REST fixture manages catalog registrations. The fixture's default JDBC catalog database is persisted in the `iceberg-catalog-data` named volume. The API and host-side Python code connect to the REST service rather than opening a local catalog database. Staging remains at `s3://${ICEBERG_CATALOG_BUCKET}/staging/`. SeaweedFS configures these static S3 identities:

- `admin`: the `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` credentials, with full administrative access.
- `lakehouse-readonly`: read and list access for the shared lakehouse bucket.

A static identity is the simplest SeaweedFS equivalent of a service account. In AWS terminology, it is a user/credential plus permissions; it is not an STS-assumable IAM role. Full IAM roles require SeaweedFS's IAM/STS configuration and an identity provider.

The read-only credentials are configured in `.env` using `SEAWEEDFS_S3_READONLY_ACCESS_KEY` and `SEAWEEDFS_S3_READONLY_SECRET_KEY`. Use unique values outside local development. The static identity configuration is in `docker/s3.json`.

## Upload the Parquet dataset

Load the project S3 settings and upload a local `datasets/operaciones_titular.parquet` export to the configured SeaweedFS bucket:

```bash
set -a
source .env
set +a

aws s3 cp datasets/operaciones_titular.parquet \
  "s3://${ICEBERG_CATALOG_BUCKET}/lab/parquet/operaciones_titular.parquet" \
  --endpoint-url "$AWS_ENDPOINT_URL_S3"

aws s3 ls "s3://${ICEBERG_CATALOG_BUCKET}/lab/parquet/" \
  --endpoint-url "$AWS_ENDPOINT_URL_S3"
```

This writes the object to:

```text
s3://lakehouse/lab/parquet/operaciones_titular.parquet
```

The Parquet upload is optional; operation/holder-risk consolidation writes
Iceberg data to `exposed.operaciones_titular` through `consolidate`.

Generate a CRG Module I fixed-width file directly in its entity/module/date
staging prefix with Spark:

```bash
uv run --package jobs jobs generate-fixed-width \
  --entity 1234 --module I --date 20261224 --records 500 --seed 7
```

The command writes a Spark part file under
`s3://${ICEBERG_CATALOG_BUCKET}/staging/input/entidad/1234/modulo/i/20261224/`;
it does not create a local copy. Re-running with the same entity, module, and
date overwrites that output directory without affecting other dates.

Ingest only that generation date with:

```bash
uv run --package jobs jobs ingest --date 20261224
```

Ingestion deletes rows from the registered tables in the `raw` namespace once
before appending records from the discovered files. It does not rewrite or
clean up their S3 data files.
