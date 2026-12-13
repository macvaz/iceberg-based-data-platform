"""Request models for TableDefinition-driven operations."""

from typing import Literal

from pydantic import BaseModel, Field


class GenerateDataRequest(BaseModel):
    """Parameters for generating one partition of synthetic table data."""

    month: int | None = Field(default=202603, ge=100001, le=999912)
    rows: int = Field(default=1_000_000, ge=1_000_000, le=50_000_000)
    seed: int | None = 83
    mode: Literal["create", "append", "overwrite"] = "append"
