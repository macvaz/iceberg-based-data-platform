"""Registry of table definitions provided by this package."""

from commons.datamodel.definitions import TableDefinition

from datamodel.tables.exposed.riesgo_agregado import RIESGO_AGREGADO_TABLE
from datamodel.tables.modeled.resultado_validaciones import RESULTADO_VALIDACIONES_TABLE
from datamodel.tables.raw.di001 import DI001
from datamodel.tables.raw.di002 import DI002
from datamodel.tables.raw.di003 import DI003

TABLE_DEFINITIONS = (
    RIESGO_AGREGADO_TABLE,
    RESULTADO_VALIDACIONES_TABLE,
    DI001,
    DI002,
    DI003,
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
