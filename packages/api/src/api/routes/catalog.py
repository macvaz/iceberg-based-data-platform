"""Catalog discovery routes."""

from __future__ import annotations

from typing import Any

from commons.datamodel.definitions import TableDefinition
from fastapi import APIRouter, HTTPException

from ..services.iceberg_catalog import iceberg_rest_catalog
from ..services.table_descriptions import get_table_definition

router = APIRouter()


def serialize_column(column: Any) -> dict[str, Any]:
    serialized = {
        "name": column.name,
        "type": str(column.dtype),
        "nullable": column.nullable,
    }
    if column.length is not None:
        serialized["length"] = column.length
    if column.domain:
        serialized["domain"] = ", ".join(str(value.code) for value in column.domain)
    if column.domain_expr:
        serialized["domain_expr"] = column.domain_expr
    return serialized


def serialize_table_definition(definition: TableDefinition) -> dict[str, Any]:
    try:
        record_size_bytes = definition.record_size_bytes
    except ValueError:
        record_size_bytes = None
    return {
        "name": definition.name,
        "description": definition.description,
        "format": definition.format,
        "columns": [serialize_column(column) for column in definition.columns],
        "record_size_bytes": record_size_bytes,
        "business_key": list(definition.business_key),
        "records_per_business_key": definition.records_per_business_key,
        "partition_columns": list(definition.partition_columns),
    }


def require_catalog_definition(table_name: str) -> TableDefinition:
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

    try:
        return get_table_definition(unqualified_name)
    except KeyError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


@router.get("/catalog", tags=["Catalog"])
def table_definitions() -> dict[str, list[str]]:
    """List tables currently present in the exposed Iceberg namespace."""
    return {"tables": iceberg_rest_catalog.list_tables(namespace="exposed")}


@router.get("/catalog/definition", tags=["Catalog"])
def table_definition(table_name: str = "operaciones_titular") -> dict[str, Any]:
    return serialize_table_definition(require_catalog_definition(table_name))
