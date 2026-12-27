"""Registry of fixed-width file modules provided by this package."""

from collections.abc import Mapping
from dataclasses import dataclass
from importlib.resources import files
from typing import Any

import yaml
from commons.datamodel.definitions import FileField
from commons.datamodel.tables_from_yaml import file_fields_from_yaml

from datamodel.domains import DOMAIN_EXPRESSIONS, DOMAIN_OPTIONS
from datamodel.tables.registry import list_table_definitions_by_namespace


@dataclass(frozen=True, slots=True)
class ModuleDefinition:
    """A named fixed-width module schema and its record layout."""

    name: str
    display_name: str
    application: str
    fields: tuple[FileField, ...]
    header_record_type: str
    detail_record_types: tuple[str, ...]
    raw_tables: Mapping[str, str]
    trailer_record_type: str
    record_order: tuple[str, ...]


def _string(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"Module metadata {name!r} must be a non-empty string")
    return value


def _string_tuple(value: Any, name: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not value:
        raise ValueError(f"Module metadata {name!r} must be a non-empty list")
    return tuple(_string(item, name) for item in value)


def _raw_tables(value: Any, detail_record_types: tuple[str, ...]) -> dict[str, str]:
    """Require an explicit registered raw target for every detail record type."""
    if not isinstance(value, dict) or not value:
        raise ValueError("Module metadata 'raw_tables' must be a non-empty mapping")
    tables = {
        _string(record_type, "raw_tables record type"): _string(
            table_name, "raw_tables table name"
        )
        for record_type, table_name in value.items()
    }
    if set(tables) != set(detail_record_types):
        raise ValueError(
            "Module metadata 'raw_tables' must map exactly the detail_record_types"
        )
    registered = {
        definition.name
        for namespace, definition in list_table_definitions_by_namespace()
        if namespace == "raw"
    }
    unknown = set(tables.values()) - registered
    if unknown:
        raise ValueError(
            "Module metadata 'raw_tables' references unregistered raw tables: "
            + ", ".join(sorted(unknown))
        )
    return tables


def _load_module(resource: Any) -> ModuleDefinition:
    source = resource.read_text(encoding="utf-8")
    try:
        data = yaml.safe_load(source)
    except yaml.YAMLError as error:
        raise ValueError(f"Invalid module schema {resource}: {error}") from error
    if not isinstance(data, dict):
        raise TypeError(f"Invalid module schema {resource}: expected a mapping")
    metadata = data.get("module")
    if not isinstance(metadata, dict):
        raise TypeError(f"Invalid module schema {resource}: missing module metadata")

    name = resource.name.rsplit(".", maxsplit=1)[0]
    try:
        fields = file_fields_from_yaml(
            source,
            domain_options=DOMAIN_OPTIONS,
            domain_exprs=DOMAIN_EXPRESSIONS,
        )
        detail_record_types = _string_tuple(
            metadata["detail_record_types"], "detail_record_types"
        )
        return ModuleDefinition(
            name=name,
            display_name=_string(metadata["name"], "name"),
            application=resource.parent.name,
            fields=fields,
            header_record_type=_string(
                metadata["header_record_type"], "header_record_type"
            ),
            detail_record_types=detail_record_types,
            raw_tables=_raw_tables(metadata["raw_tables"], detail_record_types),
            trailer_record_type=_string(
                metadata["trailer_record_type"], "trailer_record_type"
            ),
            record_order=_string_tuple(metadata["record_order"], "record_order"),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"Invalid module schema {resource}: {error}") from error


def _module_schemas(directory: Any) -> tuple[ModuleDefinition, ...]:
    modules = []
    for resource in sorted(directory.iterdir(), key=lambda entry: entry.name):
        if resource.is_dir():
            modules.extend(_module_schemas(resource))
        elif resource.is_file() and resource.name.endswith(".yml"):
            modules.append(_load_module(resource))
    return tuple(modules)


MODULE_DEFINITIONS = _module_schemas(files("datamodel.modules"))
if not MODULE_DEFINITIONS:
    raise ValueError("No YAML module definitions found in datamodel.modules")

_DEFINITIONS_BY_NAME = {definition.name: definition for definition in MODULE_DEFINITIONS}
if len(_DEFINITIONS_BY_NAME) != len(MODULE_DEFINITIONS):
    raise ValueError("Duplicate module definitions across YAML files")


def get_module_definition(name: str) -> ModuleDefinition:
    """Resolve a registered module definition by its YAML filename stem."""
    try:
        return _DEFINITIONS_BY_NAME[name]
    except KeyError as error:
        raise KeyError(f"Unknown module definition: {name}") from error


def list_module_definitions() -> tuple[ModuleDefinition, ...]:
    """Return the module definitions registered by this package."""
    return MODULE_DEFINITIONS


__all__ = (
    "MODULE_DEFINITIONS",
    "ModuleDefinition",
    "get_module_definition",
    "list_module_definitions",
)
