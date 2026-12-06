"""Shared helpers for API routes that operate on catalog tables."""

from __future__ import annotations

import os
import re

from fastapi import HTTPException

from commons.datamodel.definitions import (
    TableDefinition,
    get_table_definition,
    list_table_definitions,
)
from commons.lance.catalog import LanceCatalog

TABLE_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
CATALOG_NAMESPACE = os.getenv("LANCE_CATALOG_NAMESPACE", "curated")
lance_catalog = LanceCatalog(CATALOG_NAMESPACE)


def require_table_definition(table_name: str) -> TableDefinition:
    try:
        return get_table_definition(table_name)
    except KeyError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error


def normalize_table_name(table_name: str, namespace: str = CATALOG_NAMESPACE) -> str:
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
            _, partition_value = catalog.get_partition_value(table_name, column_values)
            return catalog.get_partition_location(table_name, partition_value)
        return catalog.get_location(table_name)
    except (RuntimeError, ValueError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
