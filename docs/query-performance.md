# Query performance

All query commands share the same index, value, field, and value-format behavior.
Each `--indexes` item is paired with the corresponding `--values` item by position,
and conditions are combined with `AND`.

Input formats:

- `holder_id`: string
- `date_time`: `YYYY-MM-DD`
- `month`: integer in `YYYYMM` form; it selects the partition
- Other columns: values matching their Arrow schema types

The examples select the `202603` month partition. Add `holder_id` as a second
condition when filtering to a particular holder.

## Polars query

```bash
uv run query_polars \
  --indexes month \
  --values "202603" \
  --fields month,holder_id,date_time,product_type,drawn_total_keur
```

The Polars command supports:

- `--lance [DATASET]` to query a Lance dataset; defaults to `aggregated_risk`.
- `--parquet [DATASET]` to query a Parquet dataset; defaults to `aggregated_risk`.
- `--indexes INDEXES` for comma-separated condition columns, such as `holder_id`.
- `--values VALUES` for comma-separated values in the same order as `--indexes`.
- `--fields FIELDS` for comma-separated returned columns, or `*` for every column.

By default, it queries all rows in the `aggregated_risk` table's `202603` partition:

```bash
uv run query_polars
```

Choose one dataset explicitly:

```bash
uv run query_polars --lance aggregated_risk
uv run query_polars --parquet aggregated_risk
```

If both `--lance` and `--parquet` are specified, Polars queries and compares both
result sets and reports if their rows differ.

## DuckDB query

```bash
uv run query_duckdb \
  --indexes month \
  --values "202603" \
  --fields month,holder_id,date_time,product_type,drawn_total_keur
```

The DuckDB command uses the same arguments and dataset selection behavior as
`query_polars`. For Lance, it uses native Lance filtering and DuckDB result
ordering; for Parquet, it reads the dataset directly with DuckDB.

```bash
uv run query_duckdb --lance aggregated_risk
uv run query_duckdb --parquet aggregated_risk
uv run query_duckdb \
  --indexes month \
  --values "202603" \
  --fields month,holder_id,date_time,product_type,drawn_total_keur
```

## Native Lance query

```bash
uv run query_native \
  --indexes month \
  --values "202603" \
  --fields month,holder_id,date_time,product_type,drawn_total_keur
```

`query_native` accepts `--lance [DATASET]`, `--indexes`, `--values`, and `--fields`,
but it does not support querying Parquet or comparing two engines. It uses Lance
scanners directly with Lance scalar-index filtering and native result ordering,
without importing Polars or DuckDB.

```bash
uv run query_native --lance aggregated_risk
uv run query_native --indexes month --values "202603"
```

## Query response configuration

Every query implementation reports:

- The selected dataset path
- Execution time
- Output row count
- Output column count
- Estimated in-memory result size

For Lance queries, the response also includes the generated Lance filter and
`LanceRead`/`ScalarIndexQuery` plan metrics. Use `--fields` to control the projected
result columns; it accepts a comma-separated field list and defaults to `*`, which
returns every column.

## Disk layout

Record storage size and active index sizes after generating the aggregated-risk
dataset; they depend on the row count and generated value distribution.

## Lookup performance

| Path | Mechanism | Time |
|---|---|---:|
| DuckDB on Parquet | Scan and filter | Measure on the generated dataset |
| Polars on Parquet | Scan and filter | Measure on the generated dataset |
| Polars on Lance | Indexed lookup | Measure on the generated dataset |
| Native Lance | Indexed lookup | Measure on the generated dataset |
| DuckDB on Lance (Arrow scan) | Indexed lookup with filter pushdown | Measure on the generated dataset |

## Projection impact

Compare full-row queries with projected queries on the same generated table:

Use `--fields '*'` for all fields and a comma-separated `--fields` list such as
`month,holder_id,date_time,drawn_total_keur` for projection. Record bytes read, IOPS,
and elapsed time from each query run.
