"""Table definitions for the commons datamodel."""

from commons.lance.table_metadata import TableMetadata

from .aggregated_risk import AGGREGATED_RISK_TABLE

TABLES = {AGGREGATED_RISK_TABLE.name: AGGREGATED_RISK_TABLE}


def get_table_metadata(name: str) -> TableMetadata:
    """Resolve metadata for a registered table."""
    try:
        return TABLES[name]
    except KeyError as error:
        raise KeyError(f"Unknown table metadata: {name}") from error


__all__ = [
    "AGGREGATED_RISK_TABLE",
    "TABLES",
    "get_table_metadata",
]
