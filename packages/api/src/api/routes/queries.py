"""DuckDB table query routes."""

from __future__ import annotations

import sys

import duckdb
from datamodel.defaults import (
    DEFAULT_FILTER_COLUMNS,
    DEFAULT_FILTER_VALUES,
)
from fastapi import APIRouter, HTTPException, Query

from ..models import QueryResponse
from ..queries.duckdb_query import DuckDBQuery
from ..queries.helpers import parse_column_value
from ..services.common import require_table_definition
from ..services.iceberg_catalog import iceberg_rest_catalog

router = APIRouter()
duckdb_query = DuckDBQuery()


def _deep_size(value: object, seen: set[int] | None = None) -> int:
    """Estimate the in-memory size of a native query result."""
    if seen is None:
        seen = set()
    value_id = id(value)
    if value_id in seen:
        return 0
    seen.add(value_id)

    size = sys.getsizeof(value)
    if isinstance(value, dict):
        size += sum(
            _deep_size(key, seen) + _deep_size(item, seen)
            for key, item in value.items()
        )
    elif isinstance(value, (list, tuple, set, frozenset)):
        size += sum(_deep_size(item, seen) for item in value)
    return size


def execute_query(
    table_name: str,
    filter_columns: list[str],
    raw_values: list[str],
    requested_columns: list[str] | None,
    limit: int,
) -> QueryResponse:
    unqualified_name = table_name.removeprefix("exposed.")
    if (
        not unqualified_name
        or "." in unqualified_name
        or f"exposed.{unqualified_name}"
        not in iceberg_rest_catalog.list_tables(namespace="exposed")
    ):
        raise HTTPException(
            status_code=404,
            detail=f"Table not found in exposed namespace: {table_name}",
        )

    require_table_definition(unqualified_name)
    column_values: dict[str, object] = {}
    for column, raw_value in zip(filter_columns, raw_values, strict=True):
        if not raw_value:
            raise HTTPException(
                status_code=422, detail=f"The value for '{column}' must not be empty"
            )
        try:
            column_values[column] = parse_column_value(
                unqualified_name, column, raw_value
            )
        except SystemExit as error:
            raise HTTPException(status_code=422, detail=str(error)) from error

    columns = (
        None if requested_columns is None else list(dict.fromkeys(requested_columns))
    )
    query_filter = " AND ".join(
        f"{column} == {value!r}" for column, value in column_values.items()
    )
    try:
        result_rows, result_columns, elapsed = duckdb_query.query(
            table_name=unqualified_name,
            namespace="exposed",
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
        row_count=len(result_rows),
        column_count=len(result_columns),
        estimated_size_bytes=_deep_size((result_columns, result_rows)),
        columns=result_columns,
        rows=[dict(zip(result_columns, row, strict=True)) for row in result_rows],
    )


@router.get(
    "/tables/query",
    tags=["Queries"],
    response_model_exclude_none=True,
)
def query_table_get(
    table_name: str = "operaciones_titular",
    filter_columns: str = Query(
        DEFAULT_FILTER_COLUMNS, description="Comma-separated columns to filter by"
    ),
    values: str = Query(
        DEFAULT_FILTER_VALUES,
        description="Comma-separated values in filter-column order",
    ),
    fields: str = Query("*", description="Comma-separated returned columns, or '*'"),
    limit: int = Query(100, ge=1, le=10_000),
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
    )
