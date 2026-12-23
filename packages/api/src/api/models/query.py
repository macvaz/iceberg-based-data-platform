"""Models for table query responses."""

from typing import Any, Literal

from pydantic import BaseModel


class QueryResponse(BaseModel):
    table: str
    iceberg_filter: str | None = None
    execution_time_ms: float
    row_count: int
    column_count: int
    estimated_size_bytes: int
    columns: list[str]
    rows: list[dict[str, Any]]


class ReportResponse(BaseModel):
    titular: str
    fproceso: int
    report_type: Literal["detailed", "aggregated"]
    execution_time_ms: float
    row_count: int
    column_count: int
    estimated_size_bytes: int
    columns: list[str]
    rows: list[dict[str, Any]]
