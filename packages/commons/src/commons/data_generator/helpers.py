"""Utilities for generating backend-neutral batches from table definitions."""

from __future__ import annotations

import calendar
import datetime as dt
import random
import re
import string
from collections.abc import Iterable, Mapping
from decimal import Decimal
from enum import Enum
from typing import Any

from commons.datamodel.definitions import TableDefinition

FieldValues = Mapping[str, Iterable[Any]]
GeneratedBatch = dict[str, list[Any]]

DEFAULT_BATCH_SIZE_BYTES = 1024 * 1024
DEFAULT_SCHEMA_BATCH_SIZE = 65_536


def _domain_values(values: Iterable[Any]) -> list[Any]:
    if isinstance(values, type) and issubclass(values, Enum):
        return [member.value for member in values]

    if isinstance(values, (str, bytes)):
        return [values]

    try:
        domain = list(values)
    except TypeError as error:
        raise TypeError(
            "Field domain must be an iterable of possible values"
        ) from error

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
        if dtype.kind == "string":
            prefix = column.name[: max(1, (column.length or 32) - 6)]
            values = [f"{prefix}_{index:05d}" for index in range(count)]
        elif dtype.kind == "integer":
            if column.name == "fproceso":
                values = [
                    rng.randint(2000, 2026) * 100 + rng.randint(1, 12)
                    for _ in range(count)
                ]
            else:
                upper_bound = (1 << (dtype.bit_width - 1)) - 1
                upper_bound = min(upper_bound, 1_000_000)
                values = [rng.randint(0, upper_bound) for _ in range(count)]
        elif dtype.kind == "floating":
            values = [rng.random() * 1_000_000 for _ in range(count)]
        elif dtype.kind == "boolean":
            values = [False, True]
        elif dtype.kind in ("date", "timestamp"):
            fproceso_values = fixed_values.get("fproceso")
            if column.name == "fecha_hora" and fproceso_values:
                fproceso_value = next(iter(fproceso_values))
                year, month_number = divmod(int(fproceso_value), 100)
                if year < 1 or not 1 <= month_number <= 12:
                    raise ValueError("fproceso values must be in YYYYMM format")
                days_in_month = calendar.monthrange(year, month_number)[1]
                if dtype.kind == "timestamp":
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
            elif dtype.kind == "timestamp":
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

    if column.length is not None and column.dtype.kind == "string":
        values = [str(value)[-column.length :] for value in values]
    if column.nullable:
        values.append(None)
    return values


def _validate_domain(column: Any, domain: list[Any]) -> None:
    """Validate that sampled values match the project-owned column type."""
    dtype = column.dtype
    for value in domain:
        if value is None:
            if not column.nullable:
                raise ValueError(
                    f"Non-nullable field {column.name!r} cannot have null in its domain"
                )
            continue

        valid = True
        if dtype.kind == "boolean":
            valid = isinstance(value, bool)
        elif dtype.kind == "integer":
            lower = -(1 << (dtype.bit_width - 1))
            upper = (1 << (dtype.bit_width - 1)) - 1
            valid = isinstance(value, int) and not isinstance(value, bool)
            valid = valid and lower <= value <= upper
        elif dtype.kind == "floating":
            valid = isinstance(value, (int, float)) and not isinstance(value, bool)
        elif dtype.kind == "string":
            valid = isinstance(value, str)
            if valid and column.length is not None:
                valid = len(value) <= column.length
        elif dtype.kind == "binary":
            valid = isinstance(value, bytes)
            if valid and dtype.byte_width is not None:
                valid = len(value) == dtype.byte_width
            elif valid and column.length is not None:
                valid = len(value) <= column.length
        elif dtype.kind == "timestamp":
            valid = isinstance(value, dt.datetime)
        elif dtype.kind == "date":
            valid = isinstance(value, dt.date) and not isinstance(value, dt.datetime)
        elif dtype.kind == "decimal":
            valid = isinstance(value, Decimal)

        if not valid:
            raise ValueError(
                f"Invalid value {value!r} for field {column.name!r} "
                f"with type {dtype}"
            )


def iter_generate_batches(
    definition: TableDefinition,
    field_values: FieldValues | int | None = None,
    row_count: int | None = None,
    seed: int | None = None,
    batch_size: int | None = None,
) -> Iterable[GeneratedBatch]:
    """Yield bounded column-oriented Python batches from a table definition.

    Coded domains and domain expressions come from the definition;
    ``field_values`` can override generated values for otherwise unconstrained
    columns. Each batch maps column names to lists of values.
    """
    if not isinstance(definition, TableDefinition):
        raise TypeError("definition must be a TableDefinition")
    if isinstance(field_values, int):
        if row_count is not None:
            raise TypeError("row_count was provided more than once")
        row_count = field_values
        field_values = None
    field_values = field_values or {}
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
            expression_count = max(1, min(row_count or 1, 256))
            if (
                definition.records_per_business_key is not None
                and name in definition.business_key
            ):
                min_records = definition.records_per_business_key - 2
                group_count = ((row_count or 0) + min_records - 1) // min_records
                expression_count = max(expression_count, group_count * 2)
            values += tuple(
                _expression_values(
                    column.domain_expr,
                    expression_count,
                    domain_rng,
                )
            )
        if column.nullable:
            values += (None,)
        domains[name] = values
    domains.update(
        {name: _domain_values(values) for name, values in field_values.items()}
    )
    for column in definition.columns:
        if column.name not in domains:
            domains[column.name] = _default_domain(
                column, row_count or 0, domain_rng, domains
            )

    if batch_size is None:
        batch_size = DEFAULT_SCHEMA_BATCH_SIZE
        try:
            record_size_bytes = definition.record_size_bytes
        except ValueError:
            # Some legacy definitions have variable-width columns without
            # a declared maximum length, so retain the safe row default.
            pass
        else:
            if record_size_bytes > 0:
                batch_size = max(1, DEFAULT_BATCH_SIZE_BYTES // record_size_bytes)
    if row_count is None:
        raise TypeError("row_count is required")
    if row_count < 0:
        raise ValueError("row_count must be zero or greater")
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    schema_fields = {column.name for column in definition.columns}
    domain_fields = set(domains)

    missing = schema_fields - domain_fields
    if missing:
        raise ValueError(f"Missing field domains: {', '.join(sorted(missing))}")

    unknown = domain_fields - schema_fields
    if unknown:
        raise ValueError(f"Unknown field domains: {', '.join(sorted(unknown))}")

    domains = {
        column.name: _domain_values(domains[column.name])
        for column in definition.columns
    }
    for column in definition.columns:
        _validate_domain(column, domains[column.name])

    rng = random.Random(seed)

    if (
        definition.records_per_business_key is not None
        and definition.business_key
    ):
        records_per_key = definition.records_per_business_key
        min_records = records_per_key - 2
        max_records = records_per_key + 2
        key_domains = [
            tuple(dict.fromkeys(domains[name])) for name in definition.business_key
        ]
        combination_count = 1
        for key_domain in key_domains:
            combination_count *= len(key_domain)

        group_sizes: list[int] = []
        generated_row_count = 0
        while generated_row_count < row_count:
            group_size = rng.randint(min_records, max_records)
            group_sizes.append(group_size)
            generated_row_count += group_size
        if len(group_sizes) > combination_count:
            raise ValueError(
                "Not enough unique business-key combinations for the requested "
                f"row_count ({combination_count} available, {len(group_sizes)} required)"
            )

        key_ranks = rng.sample(range(combination_count), len(group_sizes))
        key_combinations: list[tuple[Any, ...]] = []
        for rank in key_ranks:
            values: list[Any] = []
            for key_domain in reversed(key_domains):
                values.append(key_domain[rank % len(key_domain)])
                rank //= len(key_domain)
            key_combinations.append(tuple(reversed(values)))

        schema_names = [column.name for column in definition.columns]
        key_indexes = {
            name: index for index, name in enumerate(definition.business_key)
        }
        buffer: dict[str, list[Any]] = {name: [] for name in schema_names}

        def make_batch() -> GeneratedBatch:
            return buffer

        for group_size, key_values in zip(group_sizes, key_combinations):
            for _ in range(group_size):
                for column in definition.columns:
                    if column.name in key_indexes:
                        value = key_values[key_indexes[column.name]]
                    else:
                        value = rng.choice(domains[column.name])
                    buffer[column.name].append(value)
                if len(buffer[schema_names[0]]) == batch_size:
                    yield make_batch()
                    buffer = {name: [] for name in schema_names}

        if buffer[schema_names[0]]:
            yield make_batch()
        return

    for offset in range(0, row_count, batch_size):
        current_batch_size = min(batch_size, row_count - offset)
        yield {
            column.name: [
                rng.choice(domains[column.name]) for _ in range(current_batch_size)
            ]
            for column in definition.columns
        }


def generate_table(
    definition: TableDefinition,
    field_values: FieldValues | int | None = None,
    row_count: int | None = None,
    seed: int | None = None,
) -> GeneratedBatch:
    """Generate a column-oriented Python table by sampling each column's domain."""
    batches = iter_generate_batches(
        definition,
        field_values=field_values,
        row_count=row_count,
        seed=seed,
    )
    output = {column.name: [] for column in definition.columns}
    for batch in batches:
        for name, values in output.items():
            values.extend(batch[name])
    return output


__all__ = (
    "FieldValues",
    "GeneratedBatch",
    "generate_table",
    "iter_generate_batches",
)
