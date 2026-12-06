"""Utilities for generating PyArrow tables from schemas and field domains."""

from __future__ import annotations

import random
from collections.abc import Iterable, Mapping
from enum import Enum
from typing import Any

import pyarrow as pa

from commons.datamodel.definitions import TableDefinition

FieldValues = Mapping[str, Iterable[Any]]


def _domain_values(values: Iterable[Any]) -> list[Any]:
    if isinstance(values, type) and issubclass(values, Enum):
        return [member.value for member in values]

    if isinstance(values, (str, bytes)):
        return [values]

    try:
        domain = list(values)
    except TypeError as error:
        raise TypeError("Field domain must be an iterable of possible values") from error

    if not domain:
        raise ValueError("Field domain cannot be empty")

    return [member.value if isinstance(member, Enum) else member for member in domain]


def generate_table(
    schema: pa.Schema | TableDefinition,
    field_values: FieldValues | int | None = None,
    row_count: int | None = None,
    seed: int | None = None,
) -> pa.Table:
    """Generate rows by sampling each column's domain.

    With a ``TableDefinition``, coded domains come from the definition and
    ``field_values`` supplies domains for columns without one. With a bare
    ``pa.Schema``, ``field_values`` must supply a domain for every field.

    The schema form retains the original positional call shape:
    ``generate_table(schema, field_values, row_count)``. For a definition,
    ``row_count`` can be passed by keyword or as the second positional argument.
    """
    if isinstance(schema, TableDefinition):
        definition = schema
        if isinstance(field_values, int):
            if row_count is not None:
                raise TypeError("row_count was provided more than once")
            row_count = field_values
            field_values = None
        if field_values is None:
            field_values = {}
        coded_columns = {
            column.name: column
            for column in definition.columns
            if column.domain
        }
        overridden = coded_columns.keys() & field_values.keys()
        if overridden:
            raise ValueError(
                f"Cannot override declared column domains: {', '.join(sorted(overridden))}"
            )
        domains = {
            name: tuple(value.code for value in column.domain)
            + ((None,) if column.nullable else ())
            for name, column in coded_columns.items()
        }
        domains.update(field_values)
        schema = definition.to_schema()
    else:
        domains = field_values

    if row_count is None:
        raise TypeError("row_count is required")
    if row_count < 0:
        raise ValueError("row_count must be zero or greater")
    if domains is None:
        raise TypeError("field_values is required when schema is a PyArrow schema")

    schema_fields = {field.name for field in schema}
    domain_fields = set(domains)

    missing = schema_fields - domain_fields
    if missing:
        raise ValueError(f"Missing field domains: {', '.join(sorted(missing))}")

    unknown = domain_fields - schema_fields
    if unknown:
        raise ValueError(f"Unknown field domains: {', '.join(sorted(unknown))}")

    domains = {
        field.name: _domain_values(domains[field.name])
        for field in schema
    }
    for field in schema:
        domain = domains[field.name]
        if not field.nullable and any(value is None for value in domain):
            raise ValueError(f"Non-nullable field {field.name!r} cannot have null in its domain")
        # Validate domains even for zero-row output, where the generated array
        # would otherwise never contain a value to cast.
        pa.array(domain, type=field.type, safe=True)

    rng = random.Random(seed)

    columns = {
        field.name: pa.array(
            [rng.choice(domains[field.name]) for _ in range(row_count)],
            type=field.type,
            safe=True,
        )
        for field in schema
    }

    return pa.Table.from_arrays(
        [columns[field.name] for field in schema],
        schema=schema,
    )


__all__ = ("FieldValues", "generate_table")
