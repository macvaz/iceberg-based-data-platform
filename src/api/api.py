"""REST API for TableDefinition-driven Lance tables."""

from __future__ import annotations

import os
import re
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException, Query
from lance_namespace.errors import TableNotFoundError

from commons.data_generator.service import generate_and_write
from commons.datamodel.definitions import (
    TableDefinition,
    get_table_definition,
    list_table_definitions,
)
from commons.lance.catalog import LanceCatalog
from commons.lance.delete_table import delete_lance_table
from commons.lance.register_lance_table import register_lance_table

from .models import GenerateDataRequest, QueryResponse
from .queries.native import NativeQuery

TABLE_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
CATALOG_NAMESPACE = os.getenv("LANCE_CATALOG_NAMESPACE", "curated")

native_query = NativeQuery()
lance_catalog = LanceCatalog(CATALOG_NAMESPACE)
startup_warmup: dict[str, Any] = {"status": "not_started", "tables": []}


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Optionally prewarm Lance indexes before accepting requests."""
    tables: list[dict[str, Any]] = []
    prewarm_enabled = os.getenv("LANCE_API_PREWARM", "0").lower() in {
        "1",
        "true",
        "yes",
    }

    if prewarm_enabled:
        for table_name in list_table_names():
            if lance_catalog.is_partitioned(table_name):
                tables.append(
                    {
                        "table": table_name,
                        "warmed_indexes": [],
                        "warm_up_time_ms": 0,
                        "reason": "Partitioned tables require an explicit partition value",
                    }
                )
                continue
            location = get_table_location(table_name)
            warmed, elapsed = native_query.warm_up_indexes(location)
            tables.append(
                {
                    "table": table_name,
                    "warmed_indexes": warmed,
                    "warm_up_time_ms": elapsed * 1000,
                }
            )
        startup_warmup.update(status="completed", tables=tables)
    else:
        startup_warmup.update(
            status="disabled",
            tables=tables,
            reason="Set LANCE_API_PREWARM=1 to preload indexes at startup",
        )
    yield


api = FastAPI(
    title="TableDefinition-driven Lance API",
    description="TableDefinition discovery, table operations, and indexed Lance queries.",
    version="0.1.0",
    lifespan=lifespan,
    openapi_tags=[
        {"name": "Health", "description": "Service health and startup status."},
        {
            "name": "Catalog",
            "description": "List available table definitions and registered tables.",
        },
        {
            "name": "Table operations",
            "description": "Register, inspect, query, update, and delete tables.",
        },
    ],
)


@api.get("/health", tags=["Health"])
def health() -> dict[str, Any]:
    return {"status": "ok", "warmup": startup_warmup}


def serialize_table_definition(definition: TableDefinition) -> dict[str, Any]:
    return {
        "name": definition.name,
        "description": definition.description,
        "columns": [
            {
                "name": column.name,
                "type": str(column.dtype),
                "nullable": column.nullable,
                "length": column.length,
                "domain": [
                    {"code": value.code, "description": value.description}
                    for value in column.domain
                ],
            }
            for column in definition.columns
        ],
        "primary_key": list(definition.primary_key),
        "partition_columns": list(definition.partition_columns),
        "index_columns": list(definition.index_columns),
    }


def require_table_definition(table_name: str) -> TableDefinition:
    try:
        return get_table_definition(table_name)
    except KeyError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


def require_registered_table(
    table_name: str,
    namespace: str = CATALOG_NAMESPACE,
) -> TableDefinition:
    definition = require_table_definition(table_name)
    if table_name not in list_table_names(namespace):
        raise HTTPException(
            status_code=404, detail=f"Lance table not registered: {table_name}"
        )
    return definition


@api.get("/table-definitions", tags=["Catalog"])
def table_definitions() -> dict[str, list[str]]:
    """List the TableDefinitions supported by this application."""
    return {"table_definitions": [item.name for item in list_table_definitions()]}


@api.get("/table-definitions/{table_name}", tags=["Catalog"])
def table_definition(table_name: str) -> dict[str, Any]:
    return serialize_table_definition(require_table_definition(table_name))


@api.get("/tables", tags=["Catalog"])
def list_tables(
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, list[str]]:
    """List registered tables that have a TableDefinition in this application."""
    return {"tables": list_table_names(namespace)}


@api.put("/tables/{table_name}", tags=["Table operations"])
def create_table(
    table_name: str,
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, Any]:
    """Register a catalog table using its TableDefinition."""
    require_table_definition(table_name)
    register_lance_table(namespace=namespace, dataset=table_name)
    catalog = LanceCatalog(namespace)
    return {
        "table": table_name,
        "namespace": namespace,
        "location": catalog.get_location(table_name),
    }


@api.post("/tables/{table_name}/data", tags=["Table operations"])
def generate_table_data(
    table_name: str,
    request: GenerateDataRequest,
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, Any]:
    """Generate and write synthetic data using the named TableDefinition."""
    require_registered_table(table_name, namespace)
    try:
        dataset = generate_and_write(
            table_name=table_name,
            row_count=request.rows,
            namespace=namespace,
            mode=request.mode,
            seed=request.seed,
            month=request.month,
        )
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    return {
        "table": table_name,
        "namespace": namespace,
        "month": request.month,
        "rows_written": request.rows,
        "mode": request.mode,
        "location": dataset.uri,
    }


@api.put("/tables/{table_name}/indexes", tags=["Table operations"])
def update_table_indexes(
    table_name: str,
    month: int | None = Query(None),
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, Any]:
    """Create or rebuild the index columns declared by the TableDefinition."""
    definition = require_registered_table(table_name, namespace)
    if not definition.index_columns:
        raise HTTPException(
            status_code=422,
            detail=f"TableDefinition {table_name!r} declares no index columns",
        )
    catalog = LanceCatalog(namespace)
    if definition.partition_columns:
        if len(definition.partition_columns) != 1:
            raise HTTPException(
                status_code=422,
                detail="Index updates support one identity partition column",
            )
        if month is None:
            raise HTTPException(
                status_code=422,
                detail="month is required for the partitioned aggregated_risk table",
            )
        year, month_number = divmod(month, 100)
        if year < 1 or not 1 <= month_number <= 12:
            raise HTTPException(
                status_code=422, detail="month must be in YYYYMM format"
            )
        try:
            dataset = catalog.open_partition(table_name, month)
        except (RuntimeError, ValueError) as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
    else:
        dataset = catalog.open_dataset(table_name)

    for column in definition.index_columns:
        dataset.create_scalar_index(column, "BTREE", replace=True)
    return {
        "table": table_name,
        "namespace": namespace,
        "month": month,
        "indexes": list(definition.index_columns),
        "location": dataset.uri,
    }


@api.delete("/tables/{table_name}", tags=["Table operations"])
def delete_table(
    table_name: str,
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, str]:
    """Delete a registered table from the Lance catalog."""
    require_table_definition(table_name)
    try:
        delete_lance_table(table=table_name, namespace=namespace)
    except TableNotFoundError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    return {"table": table_name, "namespace": namespace, "status": "deleted"}


@api.get("/tables/{table_name}", tags=["Table operations"])
def get_table(
    table_name: str,
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, Any]:
    definition = require_registered_table(table_name, namespace)
    location = LanceCatalog(namespace).get_location(table_name)
    fields = [
        {"name": field.name, "type": str(field.type), "nullable": field.nullable}
        for field in definition.to_schema()
    ]
    return {
        "table": table_name,
        "namespace": namespace,
        "path": location,
        "fields": fields,
        "partition_columns": list(definition.partition_columns),
        "index_columns": list(definition.index_columns),
    }


def execute_query(
    table_name: str,
    index_names: list[str],
    raw_values: list[str],
    requested_columns: list[str] | None,
    limit: int,
    namespace: str = CATALOG_NAMESPACE,
) -> QueryResponse:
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

    location = get_table_location(table_name, column_values, namespace)
    dataset = native_query.get_dataset(location)

    for column in index_names:
        if column not in dataset.schema.names:
            raise HTTPException(
                status_code=422, detail=f"Unknown condition column: {column}"
            )

    lance_filter = native_query.build_lance_filter(column_values)

    columns = (
        None if requested_columns is None else list(dict.fromkeys(requested_columns))
    )
    if columns is not None:
        unknown = [column for column in columns if column not in dataset.schema.names]
        if unknown:
            raise HTTPException(
                status_code=422, detail=f"Unknown columns: {', '.join(unknown)}"
            )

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
        execution_time_ms=elapsed * 1000,
        row_count=table.num_rows,
        column_count=table.num_columns,
        estimated_size_bytes=table.nbytes,
        columns=table.column_names,
        rows=table.to_pylist(),
    )


@api.get("/tables/{table_name}/query", tags=["Table operations"])
def query_table_get(
    table_name: str,
    indexes: str = Query(..., description="Comma-separated condition columns"),
    values: str = Query(
        ..., description="Comma-separated values in index-column order"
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


def normalize_table_name(
    table_name: str,
    namespace: str = CATALOG_NAMESPACE,
) -> str:
    name = table_name.strip().strip("/")
    prefix = f"{namespace}/"
    if name.startswith(prefix):
        name = name[len(prefix) :]
    elif name.startswith(f"{namespace}."):
        name = name[len(namespace) + 1 :]
    return name.removesuffix(".lance")


def list_table_names(namespace: str = CATALOG_NAMESPACE) -> list[str]:
    supported_definitions = {item.name for item in list_table_definitions()}
    catalog = lance_catalog if namespace == CATALOG_NAMESPACE else LanceCatalog(namespace)
    names = {
        normalize_table_name(name, namespace)
        for name in catalog.list_tables()
        if normalize_table_name(name, namespace)
    }
    return sorted(
        name
        for name in names
        if TABLE_NAME_PATTERN.fullmatch(name) and name in supported_definitions
    )


def validate_table_name(table_name: str) -> None:
    if not TABLE_NAME_PATTERN.fullmatch(table_name):
        raise HTTPException(status_code=400, detail="Invalid table name")


def get_table_location(
    table_name: str,
    column_values: dict[str, object] | None = None,
    namespace: str = CATALOG_NAMESPACE,
) -> str:
    validate_table_name(table_name)
    require_registered_table(table_name, namespace)
    catalog = lance_catalog if namespace == CATALOG_NAMESPACE else LanceCatalog(namespace)
    try:
        if catalog.is_partitioned(table_name):
            if column_values is None:
                raise HTTPException(
                    status_code=400,
                    detail=f"Partition value is required for table: {table_name}",
                )
            _, partition_value = catalog.get_partition_value(
                table_name, column_values
            )
            return catalog.get_partition_location(
                table_name, partition_value
            )
        return catalog.get_location(table_name)
    except (RuntimeError, ValueError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error


def main() -> None:
    uvicorn.run("api.api:api", host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()
