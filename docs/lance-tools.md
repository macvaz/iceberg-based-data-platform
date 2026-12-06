# TableDefinition-driven Lance operations

Table names, schemas, coded domains, partition columns, and index columns come
from `TableDefinition` objects. The API accepts table names rather than arbitrary
schemas or index-column lists. `aggregated_risk` is defined in
`src/commons/datamodel/aggregated_risk/table.py`.

Start the API with `uv run api`, then use the REST endpoints.

## Discover definitions and tables

```bash
curl 'http://localhost:8000/catalog'
curl 'http://localhost:8000/catalog/definition'
```

The definition endpoint returns field types, nullability, comma-separated coded
domain values, partition columns, and declared index columns. Domain explanations
are omitted to keep the response concise.

## Register a table

Register the catalog location and partition metadata from the definition:

```bash
curl -X PUT 'http://localhost:8000/tables?table_name=aggregated_risk&namespace=curated'
```

## Generate table data

The request specifies generation options; the schema, domains, and partition
column still come from the `TableDefinition`:

```bash
curl -X POST 'http://localhost:8000/tables/data?table_name=aggregated_risk&namespace=curated' \
  -H 'Content-Type: application/json' \
  -d '{"month": 202603, "rows": 100000, "seed": 42, "mode": "append"}'
```

`month` selects a partition. `rows` defaults to 1000, `mode` defaults to `append`,
and `seed` is optional. Use `create` for a new partition or `overwrite` to replace
one.

## Create or update indexes

`PUT` creates missing BTREE indexes or rebuilds the columns declared by the
definition's `index_columns` (`date_time` and `holder_id`):

```bash
curl -X PUT 'http://localhost:8000/tables/indexes?table_name=aggregated_risk&namespace=curated&month=202603'
```

There is no drop-index operation. To start over, delete the table and register it
again from its definition.

## Delete a table

```bash
curl -X DELETE 'http://localhost:8000/tables?table_name=aggregated_risk&namespace=curated'
```

## Query a partition

```bash
curl -G 'http://localhost:8000/tables/query' \
  --data-urlencode 'table_name=aggregated_risk' \
  --data-urlencode 'indexes=month' \
  --data-urlencode 'values=202603' \
  --data-urlencode 'fields=month,holder_id,date_time,product_type,drawn_total_keur' \
  --data-urlencode 'limit=100'
```
