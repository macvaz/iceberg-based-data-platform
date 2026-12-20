"""Registry of table definitions provided by this package."""

from commons.datamodel.definitions import TableDefinition

from datamodel.tables.aggregated_risk.table import AGGREGATED_RISK_TABLE
from datamodel.tables.di001 import DI001
from datamodel.tables.di002 import DI002
from datamodel.tables.di003 import DI003
from datamodel.tables.dib01 import DIB01
from datamodel.tables.validation_results.table import VALIDATION_RESULTS_TABLE
from datamodel.tables.zi990 import ZI990

TABLE_DEFINITIONS = (
    AGGREGATED_RISK_TABLE,
    VALIDATION_RESULTS_TABLE,
    DIB01,
    DI001,
    DI002,
    DI003,
    ZI990,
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
