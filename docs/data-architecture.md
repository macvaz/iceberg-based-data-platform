# Data architecture

## Data access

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

## Bucket layout

SeaweedFS uses the `LANCE_CATALOG_BUCKET` setting from `.env` as the single governed lakehouse bucket. In the current environment, that bucket is `lakehouse`:

```text
s3://lakehouse/
├── catalog/                 # Lance Directory Catalog root
│   ├── __manifest/          # V2 namespace and table manifest table
│   ├── curated/             # Curated-domain namespace
│   │   └── aggregated_risk/
│   │       ├── _transactions/
│   │       ├── _versions/
│   │       ├── data/
│   │       ├── month=202601.lance/
│   │       ├── month=202602.lance/
│   │       └── month=202603.lance/
├── staging/                 
│   └── parquet/             # Parquet datasets
|       └── aggregated_risk.parquet
```

The Lance catalog is rooted at `s3://lakehouse/catalog/`. Each table directory contains its own Lance data, manifests, transactions, and indexes. Raw source files remain under `lakehouse/landing/` until validation and conversion, while governed Lance tables live under `lakehouse/catalog/<namespace>/`.

Lifecycle policies should apply only to `landing/` and `archive/`. Do not expire Lance `_versions/` or `_transactions/` objects for active tables, because those objects participate in snapshots and ACID commits.

## Table formats


| Format | Role in this project | Main access pattern |
|---|---|---|
| Lance | Indexed primary benchmark format | Native Lance scanner, BTREE scalar indexes, and projection pushdown |
| Apache Parquet | Scan and compatibility baseline | Parallel column scans with DuckDB or Polars |
