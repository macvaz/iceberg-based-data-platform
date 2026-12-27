"""Holder risk report routes."""

from __future__ import annotations

from typing import Literal

import duckdb
from datamodel.defaults import DEFAULT_HOLDER_ID
from fastapi import APIRouter, HTTPException, Query

from ..models import ReportResponse
from .queries import _deep_size, duckdb_query

router = APIRouter()


@router.get(
    "/reports",
    tags=["Reports"],
    response_model_exclude_none=True,
)
def holder_report(
    titular: str = Query(
        DEFAULT_HOLDER_ID, min_length=1, description="Holder identifier"
    ),
    fproceso: int = Query(
        202609, ge=201001, le=209912, description="Reporting period"
    ),
    report_type: Literal["detailed", "aggregated"] = Query(..., alias="type"),
) -> ReportResponse:
    """Return detailed operation rows or risk-dimension aggregates for a holder."""
    try:
        rows, columns, elapsed = duckdb_query.query_report(
            fproceso, titular, report_type
        )
    except duckdb.CatalogException as error:
        raise HTTPException(
            status_code=404, detail="Table not registered: operaciones_titular"
        ) from error
    except (duckdb.BinderException, duckdb.ConversionException) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error

    return ReportResponse(
        titular=titular,
        fproceso=fproceso,
        report_type=report_type,
        execution_time_ms=elapsed * 1000,
        row_count=len(rows),
        column_count=len(columns),
        estimated_size_bytes=_deep_size((columns, rows)),
        columns=columns,
        rows=[dict(zip(columns, row, strict=True)) for row in rows],
    )
