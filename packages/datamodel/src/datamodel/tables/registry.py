"""Registry of table definitions provided by this package."""

from importlib.resources import files

from commons.datamodel.definitions import TableDefinition
from commons.datamodel.tables_from_yaml import tables_from_yaml

from datamodel.domains import DOMAIN_EXPRESSIONS, DOMAIN_OPTIONS

_NAMESPACED_TABLE_DEFINITIONS = tuple(
    (namespace.name, definition)
    for namespace in sorted(
        files("datamodel.tables").iterdir(), key=lambda resource: resource.name
    )
    if namespace.is_dir() and not namespace.name.startswith(("_", "."))
    for definition in tables_from_yaml(
        namespace,
        domain_options=DOMAIN_OPTIONS,
        domain_exprs=DOMAIN_EXPRESSIONS,
    )
)
TABLE_DEFINITIONS = tuple(definition for _, definition in _NAMESPACED_TABLE_DEFINITIONS)
if not TABLE_DEFINITIONS:
    raise ValueError("No YAML table definitions found in datamodel.tables")

_DEFINITIONS_BY_NAME = {definition.name: definition for definition in TABLE_DEFINITIONS}
if len(_DEFINITIONS_BY_NAME) != len(TABLE_DEFINITIONS):
    raise ValueError("Duplicate table definitions across YAML namespaces")


def get_table_definition(name: str) -> TableDefinition:
    """Resolve a registered table definition by its name."""
    try:
        return _DEFINITIONS_BY_NAME[name]
    except KeyError as error:
        raise KeyError(f"Unknown table definition: {name}") from error


def list_table_definitions() -> tuple[TableDefinition, ...]:
    """Return the table definitions registered by this package."""
    return TABLE_DEFINITIONS


def list_table_definitions_by_namespace() -> tuple[tuple[str, TableDefinition], ...]:
    """Return registered definitions with their YAML directory's namespace."""
    return _NAMESPACED_TABLE_DEFINITIONS


__all__ = (
    "TABLE_DEFINITIONS",
    "get_table_definition",
    "list_table_definitions",
    "list_table_definitions_by_namespace",
)
