"""Iceberg table query routes."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query

from ..models import QueryResponse
from ..queries.base import QueryBase
from ..queries.iceberg import IcebergQuery
from ..services.common import (
    CATALOG_NAMESPACE,
    get_catalog,
    require_registered_table,
)

router = APIRouter()
query_values = QueryBase()
iceberg_query = IcebergQuery()


def execute_query(
    table_name: str,
    index_names: list[str],
    raw_values: list[str],
    requested_columns: list[str] | None,
    limit: int,
    namespace: str = CATALOG_NAMESPACE,
) -> QueryResponse:
    require_registered_table(table_name, namespace)
    column_values: dict[str, object] = {}
    for column, raw_value in zip(index_names, raw_values, strict=True):
        if not raw_value:
            raise HTTPException(
                status_code=422, detail=f"The value for '{column}' must not be empty"
            )
        try:
            column_values[column] = query_values.parse_column_value(column, raw_value)
        except SystemExit as error:
            raise HTTPException(status_code=422, detail=str(error)) from error

    columns = (
        None if requested_columns is None else list(dict.fromkeys(requested_columns))
    )
    iceberg_catalog = get_catalog(namespace)
    iceberg_table = iceberg_catalog.load_table(table_name)
    schema_names = iceberg_table.schema().column_names
    for column in index_names:
        if column not in schema_names:
            raise HTTPException(
                status_code=422, detail=f"Unknown condition column: {column}"
            )
    if columns is not None:
        unknown = [column for column in columns if column not in schema_names]
        if unknown:
            raise HTTPException(
                status_code=422, detail=f"Unknown columns: {', '.join(unknown)}"
            )
    iceberg_filter = " AND ".join(
        f"{column} == {value!r}" for column, value in column_values.items()
    )
    table, elapsed = iceberg_query.query(
        table=iceberg_table,
        catalog=iceberg_catalog,
        column_values=column_values,
        fields=columns,
        limit=limit,
    )

    return QueryResponse(
        table=table_name,
        iceberg_filter=iceberg_filter,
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
    indexes: str = Query("month", description="Comma-separated condition columns"),
    values: str = Query(
        "202603", description="Comma-separated values in index-column order"
    ),
    fields: str = Query("*", description="Comma-separated returned columns, or '*'"),
    limit: int = Query(100, ge=1, le=10_000),
    namespace: str = Query(CATALOG_NAMESPACE),
) -> QueryResponse:
    index_names = [item.strip() for item in indexes.split(",") if item.strip()]
    raw_values = [item.strip() for item in values.split(",") if item.strip()]
    if not index_names:
        raise HTTPException(
            status_code=422, detail="indexes must contain at least one column"
        )
    if len(index_names) != len(raw_values):
        raise HTTPException(
            status_code=422,
            detail="indexes and values must contain the same number of items",
        )
    if len(index_names) != len(set(index_names)):
        raise HTTPException(
            status_code=422, detail="indexes must not contain duplicate columns"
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
        index_names,
        raw_values,
        requested_columns,
        limit,
        namespace,
    )
