"""Table registration, inspection, index, and deletion routes."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pyiceberg.exceptions import NoSuchTableError

from commons.iceberg import IcebergCatalog

from ..services.common import (
    CATALOG_NAMESPACE,
    require_registered_table,
    require_table_definition,
)

router = APIRouter()


@router.put("/tables", tags=["Table management"])
def create_table(
    table_name: str = "aggregated_risk",
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, Any]:
    """Register a catalog table using its TableDefinition."""
    definition = require_table_definition(table_name)
    catalog = IcebergCatalog(namespace)
    try:
        catalog.register_table(definition)
    except (RuntimeError, ValueError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    return {
        "table": table_name,
        "namespace": namespace,
        "location": catalog.get_location(table_name),
    }


@router.put("/tables/indexes", tags=["Table management"])
def update_table_indexes(
    table_name: str = "aggregated_risk",
    partition_value: str | None = Query(None),
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, Any]:
    """Reject index operations, which Iceberg does not support."""
    require_registered_table(table_name, namespace)
    raise HTTPException(
        status_code=422, detail="Iceberg tables do not support indexes"
    )


@router.delete("/tables", tags=["Table management"])
def delete_table(
    table_name: str = "aggregated_risk",
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, str]:
    """Delete a registered table from the Iceberg catalog."""
    require_table_definition(table_name)
    try:
        IcebergCatalog(namespace).drop_table(table_name)
    except NoSuchTableError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    return {"table": table_name, "namespace": namespace, "status": "deleted"}


