"""Table registration, inspection, index, and deletion routes."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query
from lance_namespace.errors import TableNotFoundError

from commons.lance.catalog import LanceCatalog
from commons.lance.delete_table import delete_lance_table
from commons.lance.register_lance_table import register_lance_table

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
    require_table_definition(table_name)
    register_lance_table(namespace=namespace, dataset=table_name)
    catalog = LanceCatalog(namespace)
    return {
        "table": table_name,
        "namespace": namespace,
        "location": catalog.get_location(table_name),
    }


@router.put("/tables/indexes", tags=["Table management"])
def update_table_indexes(
    table_name: str = "aggregated_risk",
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


@router.delete("/tables", tags=["Table management"])
def delete_table(
    table_name: str = "aggregated_risk",
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, str]:
    """Delete a registered table from the Lance catalog."""
    require_table_definition(table_name)
    try:
        delete_lance_table(table=table_name, namespace=namespace)
    except TableNotFoundError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    return {"table": table_name, "namespace": namespace, "status": "deleted"}


