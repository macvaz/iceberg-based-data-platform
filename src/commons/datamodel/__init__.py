"""Table definitions for the commons datamodel."""

from enum import Enum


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


from commons.lance.table_metadata import TableMetadata

from .aggregated_risk import (
    AGGREGATED_REPORT_HEADER_SCHEMA,
    AGGREGATED_RISK_SCHEMA,
    AGGREGATED_RISK_TABLE,
    Col,
    Currency,
    GuaranteeCoverage,
    InvolvementType,
    JointCollective,
    MainCollateralType,
    MainPersonalGuarantee,
    OperationStatus,
    ProductType,
    ResidualMaturity,
    RiskType,
    empty_table,
    validate_table,
)

TABLES = {AGGREGATED_RISK_TABLE.name: AGGREGATED_RISK_TABLE}


def get_table_metadata(name: str) -> TableMetadata:
    """Resolve metadata for a registered table."""
    try:
        return TABLES[name]
    except KeyError as error:
        raise KeyError(f"Unknown table metadata: {name}") from error


__all__ = (
    "AGGREGATED_REPORT_HEADER_SCHEMA",
    "AGGREGATED_RISK_SCHEMA",
    "AGGREGATED_RISK_TABLE",
    "TABLES",
    "Code",
    "Col",
    "Currency",
    "GuaranteeCoverage",
    "InvolvementType",
    "JointCollective",
    "MainCollateralType",
    "MainPersonalGuarantee",
    "OperationStatus",
    "ProductType",
    "ResidualMaturity",
    "RiskType",
    "empty_table",
    "get_table_metadata",
    "validate_table",
)
