# Querying and performance

Queries use the REST API and the table's registered `TableDefinition`. The
aggregated-risk API uses Lance's native scanner; filter and projection columns
must be present in the definition.

## Query endpoint

```http
GET /tables/query?table_name=aggregated_risk
```

Required parameters:

- `indexes`: comma-separated filter columns
- `values`: matching comma-separated values, in the same order

Optional parameters:

- `table_name`: table to query (default: `aggregated_risk`)
- `fields`: comma-separated projected columns, or `*` (the default)
- `limit`: result row limit (default 100; maximum 10,000)

For partitioned tables, include the partition column in `indexes` and `values`.
For `aggregated_risk`, `month` selects the monthly partition.

```bash
curl -G 'http://localhost:8000/tables/query' \
  --data-urlencode 'table_name=aggregated_risk' \
  --data-urlencode 'indexes=month' \
  --data-urlencode 'values=202603' \
  --data-urlencode 'fields=month,holder_id,date_time,product_type,drawn_total_keur' \
  --data-urlencode 'limit=100'
```

Add a holder filter by supplying both columns in matching order:

```bash
curl -G 'http://localhost:8000/tables/query' \
  --data-urlencode 'table_name=aggregated_risk' \
  --data-urlencode 'indexes=month,holder_id' \
  --data-urlencode 'values=202603,<holder-id>' \
  --data-urlencode 'fields=month,holder_id,date_time,drawn_total_keur' \
  --data-urlencode 'limit=100'
```

Supported value formats follow the table schema. For example, `month` is an
integer in `YYYYMM` form, `date_time` is an ISO timestamp
(`YYYY-MM-DDTHH:MM`), and
`holder_id` is a string.

## Response and metrics

The response includes the Lance filter, execution time, row and column counts,
estimated result size, returned column names, and rows. Use `fields` to project
only the columns needed by the query.

For comparisons across Lance, Polars, and DuckDB, see
[`notebooks/time_comparison.ipynb`](../notebooks/time_comparison.ipynb). Record
the workload, partition, projected fields, row count, and elapsed time when
comparing runs; results depend on the dataset and storage environment.
