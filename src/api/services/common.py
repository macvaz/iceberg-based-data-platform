"""Shared helpers for API routes that operate on catalog tables."""

from __future__ import annotations

import os
import re

from fastapi import HTTPException

from commons.datamodel.definitions import TableDefinition
from commons.iceberg import IcebergCatalog
from commons.lance.catalog import LanceCatalog

from .table_descriptions import get_table_definition, list_table_definitions

TABLE_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
CATALOG_NAMESPACE = os.getenv("LANCE_CATALOG_NAMESPACE", "curated")
lance_catalog = LanceCatalog(CATALOG_NAMESPACE)
iceberg_catalog = IcebergCatalog(CATALOG_NAMESPACE)


def catalog_for_format(table_format: str, namespace: str = CATALOG_NAMESPACE):
    if table_format == "iceberg":
        return iceberg_catalog if namespace == CATALOG_NAMESPACE else IcebergCatalog(namespace)
    return lance_catalog if namespace == CATALOG_NAMESPACE else LanceCatalog(namespace)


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
    definitions = list_table_definitions()
    supported_definitions = {item.name for item in definitions}
    names: set[str] = set()
    for table_format in {item.format for item in definitions}:
        catalog = catalog_for_format(table_format, namespace)
        names.update(
            normalized
            for name in catalog.list_tables()
            if (normalized := normalize_table_name(name, namespace))
        )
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
    if normalize_table_name(table_name, namespace) not in list_table_names(namespace):
        raise HTTPException(
            status_code=404,
            detail=f"{definition.format.capitalize()} table not registered: {table_name}",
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
    catalog = catalog_for_format(
        require_table_definition(table_name).format, namespace
    )
    try:
        if require_table_definition(table_name).format == "iceberg":
            return catalog.get_location(table_name)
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
