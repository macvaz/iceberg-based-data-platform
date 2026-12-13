"""Helpers for parsing query filter values."""

from datetime import date, datetime

import pyarrow as pa
from datamodel.aggregated_risk.table import AGGREGATED_RISK_TABLE


def _parse_value(raw_value: str) -> object:
    lowered = raw_value.lower()
    if lowered in {"true", "false"}:
        return lowered == "true"
    try:
        return int(raw_value)
    except ValueError:
        try:
            return float(raw_value)
        except ValueError:
            return raw_value


def parse_column_value(column: str, raw_value: str) -> object:
    """Convert one human-readable filter value to its typed value."""
    column_definition = next(
        (
            candidate
            for candidate in AGGREGATED_RISK_TABLE.columns
            if candidate.name == column
        ),
        None,
    )
    if column_definition is not None and pa.types.is_timestamp(column_definition.dtype):
        try:
            return datetime.fromisoformat(raw_value)
        except ValueError as error:
            raise SystemExit(
                f"Invalid {column} '{raw_value}'. Use YYYY-MM-DDTHH:MM format."
            ) from error
    if column_definition is not None and pa.types.is_date(column_definition.dtype):
        try:
            return date.fromisoformat(raw_value)
        except ValueError as error:
            raise SystemExit(
                f"Invalid {column} '{raw_value}'. Use YYYY-MM-DD format."
            ) from error
    return _parse_value(raw_value)
