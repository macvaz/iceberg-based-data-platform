"""Table registration, inspection, index, and deletion routes."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query
from lance_namespace.errors import TableNotFoundError
from pyiceberg.exceptions import NoSuchTableError

from commons.iceberg import IcebergCatalog
from commons.lance.catalog import LanceCatalog
from commons.lance.create_indexes import create_index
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
    definition = require_table_definition(table_name)
    if definition.format == "iceberg":
        catalog = IcebergCatalog(namespace)
        try:
            catalog.register_table(definition)
        except (RuntimeError, ValueError) as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
    else:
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
    partition_value: str | None = Query(None),
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, Any]:
    """Create or rebuild the index columns declared by the TableDefinition."""
    definition = require_registered_table(table_name, namespace)
    if definition.format == "iceberg":
        raise HTTPException(
            status_code=422, detail="Iceberg tables do not support indexes"
        )
    if not definition.index_columns:
        raise HTTPException(
            status_code=422,
            detail=f"TableDefinition {table_name!r} declares no index columns",
        )
    try:
        dataset = create_index(
            dataset_name=table_name,
            namespace=namespace,
            partition_value=partition_value,
        )
    except (RuntimeError, ValueError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
    return {
        "table": table_name,
        "namespace": namespace,
        "partition_value": partition_value,
        "indexes": list(definition.index_columns),
        "location": dataset.uri,
    }


@router.delete("/tables", tags=["Table management"])
def delete_table(
    table_name: str = "aggregated_risk",
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, str]:
    """Delete a registered table from its format-specific catalog."""
    definition = require_table_definition(table_name)
    try:
        if definition.format == "iceberg":
            IcebergCatalog(namespace).drop_table(table_name)
        else:
            delete_lance_table(table=table_name, namespace=namespace)
    except TableNotFoundError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except NoSuchTableError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    return {"table": table_name, "namespace": namespace, "status": "deleted"}


