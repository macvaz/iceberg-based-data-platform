# Lance tools

The shared project paths are in `src/commons/constants.py`:

- `get_parquet_dataset_path(name)` returns `datasets/<name>.parquet`.

Dataset names, partitions, and index columns come from `TableDefinition` datamodel objects.
All Lance operations use the Lance Directory Catalog and S3 object storage.

## Convert Parquet to Lance

```bash
uv run convert_from_parquet
uv run convert_from_parquet s3://lakehouse/staging/parquet/hits.parquet --partition-value 202603
```

The source is an S3 URI in `staging/parquet/`. With no source, the command uses
`staging/parquet/<table-name>.parquet` in `LANCE_CATALOG_BUCKET`. The output Lance
table or partition is resolved through the Lance Directory Catalog and written to S3.

## Create Lance indexes

```bash
uv run create_indexes
uv run create_indexes aggregated_risk --partition-value 202603
uv run create_indexes aggregated_risk --partition-value 202603 --columns holder_id date_time
```

- Positional `dataset` defaults to `aggregated_risk`.
- `--namespace` selects the catalog namespace; it defaults to `curated`.
- `--partition-value` is required for partitioned tables.
- `--columns` accepts one or more column names separated by spaces.
- Omitting `--columns` creates the table definition's default BTREE indexes.

## Remove Lance indexes

```bash
uv run drop_indexes aggregated_risk --partition-value 202603
uv run drop_indexes aggregated_risk --partition-value 202603 --indices holder_id date_time
uv run drop_indexes aggregated_risk --partition-value 202603 --indices holder_id_idx date_time_idx
```

- Positional `dataset` defaults to `aggregated_risk`.
- `--namespace` selects the catalog namespace; it defaults to `curated`.
- `--partition-value` is required for partitioned tables.
- `--indices` accepts index names or indexed column names.
- Omitting `--indices` removes every active index.
