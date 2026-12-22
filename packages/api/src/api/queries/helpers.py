"""Helpers for parsing query filter values."""

from datetime import date, datetime

from datamodel.tables.registry import get_table_definition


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


def parse_column_value(table_name: str, column: str, raw_value: str) -> object:
    """Convert one human-readable filter value to its typed value."""
    column_definition = next(
        (
            candidate
            for candidate in get_table_definition(table_name).columns
            if candidate.name == column
        ),
        None,
    )
    if column_definition is not None and column_definition.dtype.kind == "timestamp":
        try:
            return datetime.fromisoformat(raw_value)
        except ValueError as error:
            raise SystemExit(
                f"Invalid {column} '{raw_value}'. Use YYYY-MM-DDTHH:MM format."
            ) from error
    if column_definition is not None and column_definition.dtype.kind == "date":
        try:
            return date.fromisoformat(raw_value)
        except ValueError as error:
            raise SystemExit(
                f"Invalid {column} '{raw_value}'. Use YYYY-MM-DD format."
            ) from error
    return _parse_value(raw_value)
