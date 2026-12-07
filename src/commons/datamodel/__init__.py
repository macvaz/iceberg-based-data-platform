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


from commons.datamodel.aggregated_risk.table import AGGREGATED_RISK_TABLE
from commons.datamodel.aggregated_risk.table_lance import AGGREGATED_RISK_TABLE_LANCE

TABLE_DEFINITIONS = (AGGREGATED_RISK_TABLE, AGGREGATED_RISK_TABLE_LANCE)


__all__ = ("TABLE_DEFINITIONS", "Code", "validate_schema")
