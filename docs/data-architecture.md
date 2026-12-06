## 3. Data architecture

## Data access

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

## Bucket layout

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

## Table formats


| Format | Role in this project | Main access pattern |
|---|---|---|
| Lance | Indexed primary benchmark format | Native Lance scanner, BTREE scalar indexes, and projection pushdown |
| Apache Parquet | Scan and compatibility baseline | Parallel column scans with DuckDB or Polars |
