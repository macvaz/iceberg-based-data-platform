"""Shared helpers for API routes that operate on catalog tables."""

from __future__ import annotations

import os

from commons.datamodel.definitions import TableDefinition
from fastapi import HTTPException

from .table_descriptions import get_table_definition

CATALOG_NAMESPACE = os.getenv("ICEBERG_CATALOG_NAMESPACE", "curated")


def require_table_definition(table_name: str) -> TableDefinition:
    try:
        return get_table_definition(table_name)
    except KeyError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
