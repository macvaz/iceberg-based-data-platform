"""Load table definitions from YAML without executing schema code."""

from __future__ import annotations

import re
from collections.abc import Mapping
from importlib.resources.abc import Traversable
from typing import Any, get_args

import yaml

from . import types
from .definitions import (
    ColumnDefinition,
    DomainValue,
    FileField,
    RelationshipDefinition,
    RelationshipTarget,
    TableDefinition,
)

type Domains = Mapping[str, tuple[DomainValue, ...]]
type DomainOptions = Mapping[str, Domains]
type DomainExpressions = Mapping[str, str]

_SIMPLE_TYPES = {
    "boolean": types.boolean(),
    "int8": types.int8(),
    "int16": types.int16(),
    "int32": types.int32(),
    "int64": types.int64(),
    "float32": types.float32(),
    "float64": types.float64(),
    "string": types.string(),
    "binary": types.binary(),
    "date": types.date(),
    "timestamp": types.timestamp(),
}

_FILE_FIELD_KEYS = {
    "record": "record_type",
    "number": "field_number",
    "name": "field_name",
    "format": "field_format",
    "start": "start_position",
}


class _SchemaLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        self.flatten_mapping(node)
        result = super().construct_mapping(node, deep=deep)
        if len(result) != len(node.value):
            raise ValueError("Duplicate YAML mapping keys")
        return result


def _mapping(value: object, context: str) -> dict[str, Any]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise ValueError(f"{context} must be a mapping with string keys")
    return dict(value)


def _sequence(value: object, context: str) -> list[Any]:
    if not isinstance(value, list):
        raise TypeError(f"{context} must be a list")
    return value


def _expand_repetition_expr(expression: str) -> str:
    """Expand compact character repetitions such as ``N{59}`` or `` {7}``."""
    return re.sub(
        r"([A-Z ])\{([1-9]\d*)\}",
        lambda match: match.group(1) * int(match.group(2)),
        expression,
    )


def _resolve_domain_expr(value: object, domain_exprs: DomainExpressions | None) -> str:
    if not isinstance(value, str):
        raise TypeError("Domain expression must be a string")
    expression = (domain_exprs or {}).get(value, value)
    return _expand_repetition_expr(expression)


def _resolve_fixed_value(
    value: object, fixed_values: Mapping[str, str] | None
) -> object:
    if isinstance(value, str):
        return _expand_repetition_expr((fixed_values or {}).get(value, value))
    return value


def _names(value: object, context: str) -> tuple[str, ...]:
    names = _sequence(value, context)
    if not all(isinstance(name, str) and name for name in names):
        raise ValueError(f"{context} must contain non-empty column names")
    return tuple(names)


def _data_type(value: object) -> types.DataType:
    if isinstance(value, str):
        try:
            return _SIMPLE_TYPES[value]
        except KeyError as error:
            raise ValueError(f"Unsupported data type: {value!r}") from error

    data = _mapping(value, "Data type")
    kind = data.get("kind")
    if kind not in get_args(types.TypeKind):
        raise ValueError(f"Unsupported data type kind: {kind!r}")
    if kind == "array":
        data["element_type"] = _data_type(data["element_type"])
    return types.DataType(**data)


def _column(
    value: object,
    domains: Domains,
    domain_exprs: DomainExpressions | None,
) -> ColumnDefinition:
    data = _mapping(value, "Column")
    dtype = _data_type(data.pop("type"))
    description = data.pop("description", "")
    domain_name = data.pop("domain", "")
    domain_ref = data.pop("domain_ref", "")
    if not isinstance(domain_ref, str) or (domain_ref and not domain_ref.strip()):
        raise TypeError("Column domain_ref must be a non-empty string")
    if "domain_expr" in data:
        data["domain_expr"] = _resolve_domain_expr(data["domain_expr"], domain_exprs)
    if not isinstance(domain_name, str):
        raise TypeError("Column domain must be a domain name, not inline values")
    domain: tuple[DomainValue, ...] = ()
    if domain_name:
        try:
            domain = domains[domain_name]
        except KeyError as error:
            raise ValueError(f"Unknown domain: {domain_name!r}") from error
    return ColumnDefinition(
        dtype=dtype, desc=description, domain=domain, domain_ref=domain_ref, **data
    )


def domain_options_from_yaml(source: str) -> dict[str, tuple[DomainValue, ...]]:
    """Parse a YAML options document containing named coded domains."""
    try:
        data = _mapping(yaml.load(source, Loader=_SchemaLoader), "Domain options")
        definitions = _mapping(data.pop("domains"), "Domains")
        if data:
            raise ValueError(
                "Unexpected domain options fields: " + ", ".join(sorted(data))
            )
        domains: dict[str, tuple[DomainValue, ...]] = {}
        for name, values in definitions.items():
            if not name:
                raise ValueError("Domain names must be non-empty strings")
            entries = []
            for value in _sequence(values, f"Domain {name!r}"):
                entry = _mapping(value, f"Value in domain {name!r}")
                if set(entry) != {"code", "description"}:
                    raise ValueError(
                        f"Values in domain {name!r} must have code and description"
                    )
                if not all(isinstance(item, str) and item for item in entry.values()):
                    raise ValueError(
                        f"Values in domain {name!r} require non-empty string code and description"
                    )
                entries.append(DomainValue(**entry))
            domains[name] = tuple(entries)
        return domains
    except (KeyError, TypeError, yaml.YAMLError) as error:
        raise ValueError(f"Invalid YAML domain options: {error}") from error


def domain_expressions_from_yaml(source: str) -> dict[str, str]:
    """Parse a YAML defaults document containing named domain expressions."""
    try:
        data = _mapping(yaml.load(source, Loader=_SchemaLoader), "Domain expressions")
        definitions = _mapping(data.pop("domain_exprs"), "Domain expressions")
        data.pop("fixed_values", None)
        if data:
            raise ValueError(
                "Unexpected domain expression fields: " + ", ".join(sorted(data))
            )
        if not all(
            name and isinstance(expression, str) and expression
            for name, expression in definitions.items()
        ):
            raise ValueError(
                "Domain expressions require non-empty names and string values"
            )
        return definitions
    except (KeyError, TypeError, yaml.YAMLError) as error:
        raise ValueError(f"Invalid YAML domain expressions: {error}") from error


def fixed_values_from_yaml(source: str) -> dict[str, str]:
    """Parse a YAML defaults document containing named fixed values."""
    try:
        data = _mapping(yaml.load(source, Loader=_SchemaLoader), "Fixed values")
        definitions = _mapping(data.pop("fixed_values"), "Fixed values")
        data.pop("domain_exprs", None)
        if data:
            raise ValueError(
                "Unexpected fixed value fields: " + ", ".join(sorted(data))
            )
        if not all(
            name and isinstance(value, str) and value
            for name, value in definitions.items()
        ):
            raise ValueError("Fixed values require non-empty names and string values")
        return definitions
    except (KeyError, TypeError, yaml.YAMLError) as error:
        raise ValueError(f"Invalid YAML fixed values: {error}") from error


def _domains_for_imports(
    imports: tuple[str, ...],
    *,
    domains: Domains | None,
    domain_options: DomainOptions | None,
) -> dict[str, tuple[DomainValue, ...]]:
    resolved = dict(domains or {})
    for option_name in imports:
        try:
            option_domains = domain_options[option_name]  # type: ignore[index]
        except (KeyError, TypeError) as error:
            raise ValueError(
                f"Unknown domain options import: {option_name!r}"
            ) from error
        conflicts = set(resolved).intersection(option_domains)
        if conflicts:
            raise ValueError(
                "Duplicate imported domain names: " + ", ".join(sorted(conflicts))
            )
        resolved.update(option_domains)
    return resolved


def _target(value: object) -> RelationshipTarget:
    data = _mapping(value, "Relationship target")
    join_fields = _sequence(data.pop("join_fields"), "Join fields")
    return RelationshipTarget(
        join_fields=tuple(
            tuple(field) if isinstance(field, list) else field for field in join_fields
        ),
        **data,
    )


def _relationship(value: object) -> RelationshipDefinition:
    data = _mapping(value, "Relationship")
    targets = _sequence(data.pop("targets"), "Relationship targets")
    return RelationshipDefinition(
        targets=tuple(_target(target) for target in targets),
        **data,
    )


def table_from_yaml(
    source: str,
    *,
    domains: Domains | None = None,
    domain_options: DomainOptions | None = None,
    domain_exprs: DomainExpressions | None = None,
) -> TableDefinition:
    """Parse one schema and resolve imports from named YAML domain options."""
    try:
        data = _mapping(yaml.load(source, Loader=_SchemaLoader), "Table schema")
        imports = _names(data.pop("imports", []), "Imports")
        imported_domains = _domains_for_imports(
            imports, domains=domains, domain_options=domain_options
        )
        columns = tuple(
            _column(column, imported_domains, domain_exprs)
            for column in _sequence(data.pop("columns"), "Columns")
        )
        business_key = _names(data.pop("business_key", []), "Business key")
        partitions = _names(data.pop("partition_columns", []), "Partition columns")
        relationships = tuple(
            _relationship(relationship)
            for relationship in _sequence(
                data.pop("relationships", []), "Relationships"
            )
        )
        column_names = {column.name for column in columns}
        if len(column_names) != len(columns):
            raise ValueError("Duplicate column names")
        unknown_keys = set(business_key) - column_names
        if unknown_keys:
            raise ValueError(
                "Unknown business key columns: " + ", ".join(sorted(unknown_keys))
            )
        return TableDefinition(
            columns=columns,
            business_key=business_key,
            partition_columns=partitions,
            relationships=relationships,
            **data,
        )
    except (KeyError, TypeError, yaml.YAMLError) as error:
        raise ValueError(f"Invalid YAML table schema: {error}") from error


def file_fields_from_yaml(
    source: str,
    *,
    domain_options: DomainOptions | None = None,
    domain_exprs: DomainExpressions | None = None,
    fixed_values: Mapping[str, str] | None = None,
) -> tuple[FileField, ...]:
    """Parse fixed-width file fields and resolve named domain imports."""
    try:
        data = _mapping(yaml.load(source, Loader=_SchemaLoader), "File schema")
        imports = _names(data.pop("imports", []), "Imports")
        data.pop("module", None)
        domains = _domains_for_imports(
            imports, domains=None, domain_options=domain_options
        )
        fields = []
        for value in _sequence(data.pop("fields"), "File fields"):
            field = _mapping(value, "File field")
            for short_name, attribute_name in _FILE_FIELD_KEYS.items():
                try:
                    field[attribute_name] = field.pop(short_name)
                except KeyError as error:
                    raise ValueError(
                        f"File field requires key {short_name!r}"
                    ) from error
            domain_name = field.pop("domain", "")
            if not isinstance(domain_name, str):
                raise TypeError("File field domain must be a domain name")
            domain_ref = field.pop("domain_ref", "")
            if not isinstance(domain_ref, str) or (domain_ref and not domain_ref.strip()):
                raise TypeError("File field domain_ref must be a non-empty string")
            if "domain_expr" in field:
                field["domain_expr"] = _resolve_domain_expr(
                    field["domain_expr"], domain_exprs
                )
            if "fixed_value" in field:
                field["fixed_value"] = _resolve_fixed_value(
                    field["fixed_value"], fixed_values
                )
            value_from = field.get("value_from")
            if value_from is not None and value_from not in {
                "file_date",
                "file_year_month",
                "record_type",
                "entity",
            }:
                raise ValueError(
                    "File field value_from must be 'file_date', "
                    "'file_year_month', 'record_type', or 'entity'"
                )
            if value_from is not None and "fixed_value" in field:
                raise ValueError(
                    "File field cannot define both value_from and fixed_value"
                )
            sequence_start = field.get("sequence_start")
            if sequence_start is not None:
                if (
                    isinstance(sequence_start, bool)
                    or not isinstance(sequence_start, int)
                    or sequence_start < 0
                ):
                    raise ValueError(
                        "File field sequence_start must be a non-negative integer"
                    )
                if not field.get("domain_expr") or field["domain_expr"] == "EMPTY":
                    raise ValueError(
                        "File field sequence_start requires a non-empty domain_expr"
                    )
                if value_from is not None or "fixed_value" in field or domain_name:
                    raise ValueError(
                        "File field sequence_start cannot be combined with "
                        "value_from, fixed_value, or domain"
                    )
            domain: tuple[DomainValue, ...] = ()
            if domain_name:
                try:
                    domain = domains[domain_name]
                except KeyError as error:
                    raise ValueError(f"Unknown domain: {domain_name!r}") from error
            fields.append(FileField(domain=domain, domain_ref=domain_ref, **field))
        if data:
            raise ValueError(
                "Unexpected file schema fields: " + ", ".join(sorted(data))
            )
        return tuple(fields)
    except (KeyError, TypeError, yaml.YAMLError) as error:
        raise ValueError(f"Invalid YAML file schema: {error}") from error


def tables_from_yaml(
    directory: Traversable,
    *,
    domains: Domains | None = None,
    domain_options: DomainOptions | None = None,
    domain_exprs: DomainExpressions | None = None,
) -> tuple[TableDefinition, ...]:
    """Discover packaged .yml schemas recursively in filename order."""
    definitions: dict[str, TableDefinition] = {}
    for resource in sorted(directory.iterdir(), key=lambda entry: entry.name):
        if resource.is_dir():
            tables = tables_from_yaml(
                resource,
                domains=domains,
                domain_options=domain_options,
                domain_exprs=domain_exprs,
            )
        elif resource.is_file() and resource.name.endswith(".yml"):
            try:
                tables = (
                    table_from_yaml(
                        resource.read_text(encoding="utf-8"),
                        domains=domains,
                        domain_options=domain_options,
                        domain_exprs=domain_exprs,
                    ),
                )
            except ValueError as error:
                raise ValueError(f"Invalid table schema {resource}: {error}") from error
        else:
            continue
        for table in tables:
            if table.name in definitions:
                raise ValueError(f"Duplicate table definition: {table.name}")
            definitions[table.name] = table
    return tuple(definitions.values())


__all__ = (
    "domain_expressions_from_yaml",
    "domain_options_from_yaml",
    "file_fields_from_yaml",
    "fixed_values_from_yaml",
    "table_from_yaml",
    "tables_from_yaml",
)
