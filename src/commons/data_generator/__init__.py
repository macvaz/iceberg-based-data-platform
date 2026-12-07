"""Utilities for generating PyArrow tables from schemas and field domains."""

from __future__ import annotations

import calendar
import datetime as dt
import random
import re
import string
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


def _expression_values(expression: str, count: int, rng: random.Random) -> list[str]:
    """Generate alternatives with literal uppercase letters and N/L tokens."""
    patterns = [pattern.strip() for pattern in expression.split("||")]
    if not patterns or any(not pattern for pattern in patterns):
        raise ValueError(f"Invalid domain expression: {expression!r}")

    tokens_by_pattern: list[list[str]] = []
    for pattern in patterns:
        tokens = re.findall(r"N|L|[A-Z]", pattern)
        if "".join(tokens) != pattern:
            raise ValueError(f"Unsupported token in domain expression {expression!r}")
        tokens_by_pattern.append(tokens)

    values: list[str] = []
    for _ in range(count):
        tokens = rng.choice(tokens_by_pattern)
        values.append(
            "".join(
                rng.choice(string.digits)
                if token == "N"
                else rng.choice(string.ascii_uppercase)
                if token == "L"
                else token
                for token in tokens
            )
        )
    return values


def _default_domain(
    column: Any,
    row_count: int,
    rng: random.Random,
    fixed_values: Mapping[str, Iterable[Any]],
) -> list[Any]:
    """Build a bounded synthetic value domain for a definition column."""
    if column.domain:
        values = [value.code for value in column.domain]
    elif column.domain_expr:
        values = _expression_values(
            column.domain_expr, max(1, min(row_count, 256)), rng
        )
    else:
        count = max(1, min(row_count, 256))
        dtype = column.dtype
        if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
            prefix = column.name[: max(1, (column.length or 32) - 6)]
            values = [f"{prefix}_{index:05d}" for index in range(count)]
        elif pa.types.is_integer(dtype):
            if column.name == "month":
                values = [
                    rng.randint(2000, 2026) * 100 + rng.randint(1, 12)
                    for _ in range(count)
                ]
            else:
                bit_width = dtype.bit_width
                upper_bound = (
                    1
                    << (
                        bit_width
                        - (0 if pa.types.is_unsigned_integer(dtype) else 1)
                    )
                ) - 1
                upper_bound = min(upper_bound, 1_000_000)
                values = [rng.randint(0, upper_bound) for _ in range(count)]
        elif pa.types.is_floating(dtype):
            values = [rng.random() * 1_000_000 for _ in range(count)]
        elif pa.types.is_boolean(dtype):
            values = [False, True]
        elif pa.types.is_date(dtype) or pa.types.is_timestamp(dtype):
            month_values = fixed_values.get("month")
            if column.name == "date_time" and month_values:
                month_value = next(iter(month_values))
                year, month_number = divmod(int(month_value), 100)
                if year < 1 or not 1 <= month_number <= 12:
                    raise ValueError("month values must be in YYYYMM format")
                days_in_month = calendar.monthrange(year, month_number)[1]
                if pa.types.is_timestamp(dtype):
                    values = [
                        dt.datetime(
                            year,
                            month_number,
                            rng.randint(1, days_in_month),
                            rng.randrange(24),
                            rng.randrange(60),
                        )
                        for _ in range(count)
                    ]
                else:
                    values = [
                        dt.date(year, month_number, rng.randint(1, days_in_month))
                        for _ in range(count)
                    ]
            elif pa.types.is_timestamp(dtype):
                start = dt.datetime(2000, 1, 1)
                values = [
                    start + dt.timedelta(seconds=rng.randrange(0, 1_000_000_000))
                    for _ in range(count)
                ]
            else:
                start_date = dt.date(2000, 1, 1)
                values = [
                    start_date + dt.timedelta(days=rng.randrange(0, 13_000))
                    for _ in range(count)
                ]
        else:
            raise ValueError(
                f"Cannot synthesize values for {column.name!r} with type {dtype}; "
                "add a supported data type or declared code domain"
            )

    if column.length is not None and (
        pa.types.is_string(column.dtype) or pa.types.is_large_string(column.dtype)
    ):
        values = [str(value)[-column.length :] for value in values]
    if column.nullable:
        values.append(None)
    return values


def iter_generate_batches(
    schema: pa.Schema | TableDefinition,
    field_values: FieldValues | int | None = None,
    row_count: int | None = None,
    seed: int | None = None,
    batch_size: int = 65_536,
) -> Iterable[pa.RecordBatch]:
    """Yield bounded Arrow batches by sampling each column's domain.

    With a ``TableDefinition``, coded domains and domain expressions come from
    the definition; ``field_values`` can override generated values for
    otherwise unconstrained columns. With a bare ``pa.Schema``, ``field_values``
    must supply a domain for every field.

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
        declared_columns = {
            column.name: column
            for column in definition.columns
            if column.domain or column.domain_expr
        }
        overridden = declared_columns.keys() & field_values.keys()
        if overridden:
            raise ValueError(
                f"Cannot override declared column domains or expressions: "
                f"{', '.join(sorted(overridden))}"
            )
        domain_rng = random.Random(seed)
        domains: dict[str, Iterable[Any]] = {}
        for name, column in declared_columns.items():
            values: tuple[Any, ...] = tuple(value.code for value in column.domain)
            if column.domain_expr:
                values += tuple(
                    _expression_values(
                        column.domain_expr,
                        max(1, min(row_count or 1, 256)),
                        domain_rng,
                    )
                )
            if column.nullable:
                values += (None,)
            domains[name] = values
        domains.update(
            {
                name: _domain_values(values)
                for name, values in field_values.items()
            }
        )
        for column in definition.columns:
            if column.name not in domains:
                domains[column.name] = _default_domain(
                    column, row_count or 0, domain_rng, domains
                )
        schema = definition.to_schema()
    else:
        domains = field_values

    if row_count is None:
        raise TypeError("row_count is required")
    if row_count < 0:
        raise ValueError("row_count must be zero or greater")
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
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

    for offset in range(0, row_count, batch_size):
        current_batch_size = min(batch_size, row_count - offset)
        columns = {
            field.name: pa.array(
                [rng.choice(domains[field.name]) for _ in range(current_batch_size)],
                type=field.type,
                safe=True,
            )
            for field in schema
        }
        yield pa.RecordBatch.from_arrays(
            [columns[field.name] for field in schema],
            schema=schema,
        )


def generate_table(
    schema: pa.Schema | TableDefinition,
    field_values: FieldValues | int | None = None,
    row_count: int | None = None,
    seed: int | None = None,
) -> pa.Table:
    """Generate a complete table by sampling each column's domain."""
    if isinstance(schema, TableDefinition):
        output_schema = schema.to_schema()
    else:
        output_schema = schema

    batches = iter_generate_batches(
        schema,
        field_values=field_values,
        row_count=row_count,
        seed=seed,
    )
    return pa.Table.from_batches(list(batches), schema=output_schema)


__all__ = ("FieldValues", "generate_table", "iter_generate_batches")
