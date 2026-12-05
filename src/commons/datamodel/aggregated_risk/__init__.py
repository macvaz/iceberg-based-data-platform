"""Public interface for the aggregated CIR risk table."""

from commons.datamodel import Code

from .constants import (
    AGGREGATED_AMOUNT_UNIT,
    DETAILED_REPORT_THRESHOLD_EUR,
    DIMENSIONS,
    DOMAINS,
    MEASURES,
    OVERDUE_DAYS_THRESHOLD,
    RISK_TYPE_BY_INVOLVEMENT,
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
)
from .schema import (
    AGGREGATED_REPORT_HEADER_SCHEMA,
    AGGREGATED_RISK_SCHEMA,
    AGGREGATED_RISK_TABLE,
    empty_table,
    validate_table,
)

__all__ = (
    "AGGREGATED_AMOUNT_UNIT",
    "AGGREGATED_REPORT_HEADER_SCHEMA",
    "AGGREGATED_RISK_SCHEMA",
    "AGGREGATED_RISK_TABLE",
    "DETAILED_REPORT_THRESHOLD_EUR",
    "DIMENSIONS",
    "DOMAINS",
    "MEASURES",
    "OVERDUE_DAYS_THRESHOLD",
    "RISK_TYPE_BY_INVOLVEMENT",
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
    "validate_table",
)
