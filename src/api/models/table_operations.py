"""Request models for TableDefinition-driven operations."""

from typing import Literal

from pydantic import BaseModel, Field


class GenerateDataRequest(BaseModel):
    """Parameters for generating one partition of synthetic table data."""

    month: int | None = Field(default=None, ge=100001, le=999912)
    rows: int = Field(default=1_000, ge=0, le=1_000_000)
    seed: int | None = None
    mode: Literal["create", "append", "overwrite"] = "append"
