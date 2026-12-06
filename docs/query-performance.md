## 5. Query performance analysis

All query commands share the same index, value, field, and value-format behavior.
Each `--indexes` item is paired with the corresponding `--values` item by position,
and conditions are combined with `AND`.

Input formats:

- `UserID`: unsigned 64-bit integer
- `WatchID` and `RefererHash`/`URLHash`: unsigned 64-bit integer
- `EventDate`: `YYYY-MM-DD`
- `ClientIP`: dotted IPv4 address
- Other columns: integer, floating-point, Boolean, or string inferred from the value

The human-readable inputs are converted to the signed or encoded representations
stored in Lance and Parquet. For example, `15985305027620249815` becomes
`-2461439046089301801` for an Int64 `UserID` column.

## Polars query

```bash
uv run query_polars \
  --indexes UserID,EventDate \
  --values "15985305027620249815,2013-07-15" \
  --fields WatchID,EventDate
```

The Polars command supports:

- `--lance [DATASET]` to query a Lance dataset; defaults to `hits`.
- `--parquet [DATASET]` to query a Parquet dataset; defaults to `hits`.
- `--indexes INDEXES` for comma-separated condition columns.
- `--values VALUES` for comma-separated values in the same order as `--indexes`.
- `--fields FIELDS` for comma-separated returned columns, or `*` for every column.

By default, it queries Lance using `hits` and `UserID = -2461439046089301801`:

```bash
uv run query_polars
```

Choose one dataset explicitly:

```bash
uv run query_polars --lance hits
uv run query_polars --parquet hits
```

If both `--lance` and `--parquet` are specified, Polars queries and compares both
result sets and reports if their rows differ.

## DuckDB query

```bash
uv run query_duckdb \
  --indexes UserID,EventDate \
  --values "15985305027620249815,2013-07-15" \
  --fields WatchID,EventDate
```

The DuckDB command uses the same arguments and dataset selection behavior as
`query_polars`. For Lance, it uses native Lance filtering and DuckDB result
ordering; for Parquet, it reads the dataset directly with DuckDB.

```bash
uv run query_duckdb --lance hits
uv run query_duckdb --parquet hits
uv run query_duckdb \
  --indexes UserID,EventDate \
  --values "15985305027620249815,2013-07-15" \
  --fields WatchID,UserID,EventDate
```

## Native Lance query

```bash
uv run query_native \
  --indexes UserID,EventDate \
  --values "15985305027620249815,2013-07-15" \
  --fields WatchID,EventDate
```

`query_native` accepts `--lance [DATASET]`, `--indexes`, `--values`, and `--fields`,
but it does not support querying Parquet or comparing two engines. It uses Lance
scanners directly with Lance scalar-index filtering and native result ordering,
without importing Polars or DuckDB.

```bash
uv run query_native --lance hits
uv run query_native --indexes UserID --values "15985305027620249815"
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

The current Lance dataset occupies approximately **24 GB**. Data files occupy
approximately **23 GB**, while active index directories occupy approximately
**1.07 GB**.

| Component | Approximate size | Share of dataset |
|---|---:|---:|
| Total Lance dataset | 24 GB | 100% |
| Data files | 23 GB | ~96% |
| Active indexes | 1.07 GB | ~4% |

Active BTREE indexes:

| Index | Column | Approximate size |
|---|---|---:|
| `UserID_idx` | `UserID` | 651 MB |
| `EventDate_idx` | `EventDate` | 443 MB |

Only active index UUID directories remain under `_indices` after orphan cleanup.

## Lookup performance

| Path | Mechanism | Time |
|---|---|---:|
| DuckDB on Parquet | Parallel scan of the full `WatchID` column (~800 MB) plus one row group | ~1.3 s |
| Polars on Parquet | Same scan with additional processing | ~16 s |
| Polars on Lance | BTREE index lookup | ~0.2 s |
| Native Lance | BTREE index lookup | ~0.03 s |
| DuckDB on Lance (Arrow scan) | BTREE index lookup with filter pushdown | ~0.03 s |

## Projection impact

Projecting 4 columns instead of 105 substantially reduced data fetch and processing:

| Metric | 105 columns | 4 columns | Change |
|---|---:|---:|---:|
| Bytes read | 118.2 KB | 42.2 KB | ~2.8× less |
| IOPS | 92 | 7 | ~13× fewer |
| Compute elapsed | 1.49 ms | 0.68 ms | ~2.2× faster |
| Total elapsed | 2.49 ms | 1.23 ms | ~2× faster |
