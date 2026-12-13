"""DuckDB table query routes."""

from __future__ import annotations

import duckdb
from datamodel.aggregated_risk.constants import (
    DEFAULT_FILTER_COLUMNS,
    DEFAULT_FILTER_VALUES,
)
from fastapi import APIRouter, HTTPException, Query

from ..models import QueryResponse
from ..queries.duckdb_query import DuckDBQuery
from ..queries.helpers import parse_column_value
from ..services.common import (
    CATALOG_NAMESPACE,
    require_table_definition,
)

router = APIRouter()
duckdb_query = DuckDBQuery()


def execute_query(
    table_name: str,
    filter_columns: list[str],
    raw_values: list[str],
    requested_columns: list[str] | None,
    limit: int,
    namespace: str = CATALOG_NAMESPACE,
) -> QueryResponse:
    require_table_definition(table_name)
    column_values: dict[str, object] = {}
    for column, raw_value in zip(filter_columns, raw_values, strict=True):
        if not raw_value:
            raise HTTPException(
                status_code=422, detail=f"The value for '{column}' must not be empty"
        )
        try:
            column_values[column] = parse_column_value(column, raw_value)
        except SystemExit as error:
            raise HTTPException(status_code=422, detail=str(error)) from error

    columns = (
        None if requested_columns is None else list(dict.fromkeys(requested_columns))
    )
    query_filter = " AND ".join(
        f"{column} == {value!r}" for column, value in column_values.items()
    )
    try:
        table, elapsed = duckdb_query.query(
            table_name=table_name,
            namespace=namespace,
            column_values=column_values,
            fields=columns,
            limit=limit,
        )
    except duckdb.CatalogException as error:
        raise HTTPException(
            status_code=404, detail=f"Table not registered: {table_name}"
        ) from error
    except (duckdb.BinderException, duckdb.ConversionException) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error

    return QueryResponse(
        table=table_name,
        iceberg_filter=query_filter,
        execution_time_ms=elapsed * 1000,
        row_count=table.num_rows,
        column_count=table.num_columns,
        estimated_size_bytes=table.nbytes,
        columns=table.column_names,
        rows=table.to_pylist(),
    )


@router.get(
    "/tables/query",
    tags=["Queries"],
    response_model_exclude_none=True,
)
def query_table_get(
    table_name: str = "aggregated_risk",
    filter_columns: str = Query(
        DEFAULT_FILTER_COLUMNS, description="Comma-separated columns to filter by"
    ),
    values: str = Query(
        DEFAULT_FILTER_VALUES,
        description="Comma-separated values in filter-column order",
    ),
    fields: str = Query("*", description="Comma-separated returned columns, or '*'"),
    limit: int = Query(100, ge=1, le=10_000),
    namespace: str = Query(CATALOG_NAMESPACE),
) -> QueryResponse:
    filter_column_names = [
        item.strip() for item in filter_columns.split(",") if item.strip()
    ]
    raw_values = [item.strip() for item in values.split(",") if item.strip()]
    if not filter_column_names:
        raise HTTPException(
            status_code=422, detail="filter_columns must contain at least one column"
        )
    if len(filter_column_names) != len(raw_values):
        raise HTTPException(
            status_code=422,
            detail="filter_columns and values must contain the same number of items",
        )
    if len(filter_column_names) != len(set(filter_column_names)):
        raise HTTPException(
            status_code=422,
            detail="filter_columns must not contain duplicate columns",
        )

    requested_columns = None
    if fields.strip() != "*":
        requested_columns = [item.strip() for item in fields.split(",") if item.strip()]
        if not requested_columns:
            raise HTTPException(
                status_code=422, detail="fields must contain column names or '*'"
            )

    return execute_query(
        table_name,
        filter_column_names,
        raw_values,
        requested_columns,
        limit,
        namespace,
    )
