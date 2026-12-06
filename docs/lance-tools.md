## 4. Lance tools

The shared dataset configuration is in `src/commons/constants.py`:

- `DATASET_NAME` selects the default dataset name (`hits`).
- `INDEX_COLUMNS` lists the configured BTREE index columns (`UserID`, `EventDate`, `ClientIP`, `RegionID`).
- `get_parquet_dataset_path(name)` returns `datasets/<name>.parquet`.
- `get_lance_dataset_path(name)` returns `datasets/<name>.lance`.

## Convert Parquet to Lance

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

## Create Lance indexes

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

## Remove Lance indexes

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

## Create a Lance dataset in the object store

A reusable table definition belongs in `src/commons/datamodel/`. Its PyArrow schema
and partition metadata are used by the Lance catalog and write helpers.

For example, `aggregated_risk` is defined in
`src/commons/datamodel/aggregated_risk/table.py`:

```bash
uv run register_lance_table --namespace curated --dataset aggregated_risk
```

The registration command creates the namespace when needed, applies the partition
properties from the datamodel, and registers `aggregated_risk`.

Generate synthetic data and write it to the registered S3-backed Lance table:

```bash
uv run generate_lance_data aggregated_risk --rows 100000 --seed 42
```

The command resolves coded columns from the `TableDefinition` domains and creates
type-appropriate sample values for other columns. It writes to the table location
resolved from the Lance catalog, using the S3 settings in `.env`. The table must
already be registered (for example, with `uv run register_lance_table
--namespace curated --dataset aggregated_risk`).

- `--rows` defaults to `1000`.
- `--namespace` defaults to `curated`.
- `--seed` makes generated data reproducible.
- `--mode` defaults to `create`; use `--mode append` for later batches.

## Partition-read experiments (ETL)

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
