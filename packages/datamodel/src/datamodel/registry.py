"""Registry of table definitions provided by this package."""

from commons.datamodel.definitions import TableDefinition

from datamodel.tables.aggregated_risk.table import AGGREGATED_RISK_TABLE
from datamodel.tables.validation_results.table import VALIDATION_RESULTS_TABLE

TABLE_DEFINITIONS = (
    AGGREGATED_RISK_TABLE,
    VALIDATION_RESULTS_TABLE,
)


def get_table_definition(name: str) -> TableDefinition:
    """Resolve a registered table definition by its name."""
    definitions = {definition.name: definition for definition in TABLE_DEFINITIONS}
    try:
        return definitions[name]
    except KeyError as error:
        raise KeyError(f"Unknown table definition: {name}") from error


def list_table_definitions() -> tuple[TableDefinition, ...]:
    """Return the table definitions registered by this package."""
    return TABLE_DEFINITIONS


__all__ = ("TABLE_DEFINITIONS", "get_table_definition", "list_table_definitions")
