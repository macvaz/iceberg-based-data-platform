"""Utilities for generating PyArrow tables from schemas and field domains."""

from __future__ import annotations

import random
from collections.abc import Iterable, Mapping
from enum import Enum
from typing import Any

import pyarrow as pa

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
    schema: pa.Schema,
    field_values: FieldValues,
    row_count: int,
    seed: int | None = None,
) -> pa.Table:
    """Generate a table whose values are sampled from the supplied field domains."""
    if row_count < 0:
        raise ValueError("row_count must be zero or greater")

    schema_fields = {field.name for field in schema}
    domain_fields = set(field_values)

    missing = schema_fields - domain_fields
    if missing:
        raise ValueError(f"Missing field domains: {', '.join(sorted(missing))}")

    unknown = domain_fields - schema_fields
    if unknown:
        raise ValueError(f"Unknown field domains: {', '.join(sorted(unknown))}")

    domains = {
        field.name: _domain_values(field_values[field.name])
        for field in schema
    }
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
