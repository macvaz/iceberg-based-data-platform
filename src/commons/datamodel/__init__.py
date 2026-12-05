"""Shared types for commons data models."""

from enum import Enum

import pyarrow as pa


class Code(str, Enum):
    """Official code and its human-readable description."""

    description: str

    def __new__(cls, code: str, description: str):
        obj = str.__new__(cls, code)
        obj._value_ = code
        obj.description = description
        return obj

    @classmethod
    def codes(cls) -> list[str]:
        return [member.value for member in cls]

    @classmethod
    def descriptions(cls) -> dict[str, str]:
        return {member.value: member.description for member in cls}


def validate_schema(table: pa.Table, schema: pa.Schema) -> list[str]:
    """Return an error if a table does not use the expected PyArrow schema."""
    if table.schema.equals(schema, check_metadata=False):
        return []
    return ["Schema does not match"]


__all__ = ("Code", "validate_schema")
