"""Synthetic data generation routes."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Query

from commons.data_generator.service import generate_and_write
from commons.iceberg import IcebergCatalog

from ..models import GenerateDataRequest
from ..services.common import (
    CATALOG_NAMESPACE,
    require_registered_table,
)

router = APIRouter()


@router.post("/tables/data", tags=["Data generator"])
def generate_table_data(
    request: GenerateDataRequest,
    table_name: str = "aggregated_risk",
    namespace: str = Query(CATALOG_NAMESPACE),
) -> dict[str, Any]:
    """Generate and write synthetic data using the named TableDefinition."""
    definition = require_registered_table(table_name, namespace)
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
    location = (
        IcebergCatalog(namespace).get_location(table_name)
        if definition.format == "iceberg"
        else dataset.uri
    )
    return {
        "table": table_name,
        "namespace": namespace,
        "month": request.month,
        "rows_written": request.rows,
        "mode": request.mode,
        "location": location,
    }
