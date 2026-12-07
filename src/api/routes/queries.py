"""Indexed Lance query routes."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query

from ..models import QueryResponse
from ..queries.iceberg import IcebergQuery
from ..queries.native import NativeQuery
from ..services.common import (
    CATALOG_NAMESPACE,
    catalog_for_format,
    get_table_location,
    require_registered_table,
)

router = APIRouter()
native_query = NativeQuery()
iceberg_query = IcebergQuery()


def execute_query(
    table_name: str,
    index_names: list[str],
    raw_values: list[str],
    requested_columns: list[str] | None,
    limit: int,
    namespace: str = CATALOG_NAMESPACE,
) -> QueryResponse:
    definition = require_registered_table(table_name, namespace)
    column_values: dict[str, object] = {}
    for column, raw_value in zip(index_names, raw_values, strict=True):
        if not raw_value:
            raise HTTPException(
                status_code=422, detail=f"The value for '{column}' must not be empty"
            )
        try:
            column_values[column] = native_query.parse_column_value(column, raw_value)
        except SystemExit as error:
            raise HTTPException(status_code=422, detail=str(error)) from error

    columns = (
        None if requested_columns is None else list(dict.fromkeys(requested_columns))
    )
    if definition.format == "iceberg":
        lance_filter = None
        iceberg_catalog = catalog_for_format("iceberg", namespace)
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
    else:
        location = get_table_location(table_name, column_values, namespace)
        dataset = native_query.get_dataset(location)

        for column in index_names:
            if column not in dataset.schema.names:
                raise HTTPException(
                    status_code=422, detail=f"Unknown condition column: {column}"
                )

        if columns is not None:
            unknown = [
                column for column in columns if column not in dataset.schema.names
            ]
            if unknown:
                raise HTTPException(
                    status_code=422, detail=f"Unknown columns: {', '.join(unknown)}"
                )

        lance_filter = native_query.build_lance_filter(column_values)
        iceberg_filter = None
        table, elapsed = native_query.query_lance(
            dataset_path=location,
            column_values=column_values,
            indexes=index_names,
            fields=columns,
            limit=limit,
        )

    return QueryResponse(
        table=table_name,
        lance_filter=lance_filter,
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
