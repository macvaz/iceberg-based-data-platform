"""Helper functions for Spark-native synthetic data generation."""

from __future__ import annotations

import datetime as dt
import random
import re
import string
from decimal import Decimal
from enum import Enum
from typing import Any

from commons.datamodel.definitions import ColumnDefinition
from commons.datamodel.sql import type_to_spark_type
from pyspark.sql import functions as F


def domain_values(values: Any) -> list[Any]:
    if isinstance(values, type) and issubclass(values, Enum):
        return [member.value for member in values]
    if isinstance(values, (str, bytes)):
        return [values]
    try:
        result = [
            member.value if isinstance(member, Enum) else member for member in values
        ]
    except TypeError as error:
        raise TypeError(
            "Field domain must be an iterable of possible values"
        ) from error
    if not result:
        raise ValueError("Field domain cannot be empty")
    return result


def synthetic_key_domain(column: ColumnDefinition, count: int) -> list[Any]:
    """Create distinct, type-correct candidates for an unconstrained key column."""
    dtype = column.dtype
    if dtype.kind == "string":
        prefix = column.name[: max(1, (column.length or 32) - 6)]
        values = [f"{prefix}_{index:05d}" for index in range(count)]
        if column.length is not None:
            values = [value[-column.length :] for value in values]
        return values
    if dtype.kind == "integer":
        if column.name == "fproceso":
            return [
                (2000 + index // 12) * 100 + (index % 12) + 1 for index in range(count)
            ]
        return list(range(count))
    if dtype.kind == "floating":
        return [float(index) for index in range(count)]
    if dtype.kind == "boolean":
        return [False, True][:count]
    if dtype.kind == "timestamp":
        start = dt.datetime(2000, 1, 1)
        return [start + dt.timedelta(seconds=index) for index in range(count)]
    if dtype.kind == "date":
        start = dt.date(2000, 1, 1)
        return [start + dt.timedelta(days=index) for index in range(count)]
    if dtype.kind == "binary" and dtype.byte_width is not None:
        width = dtype.byte_width
        return [index.to_bytes(width, "big") for index in range(count)]
    if dtype.kind == "binary":
        return [
            index.to_bytes(max(1, (count.bit_length() + 7) // 8), "big")
            for index in range(count)
        ]
    if dtype.kind == "decimal":
        assert dtype.scale is not None  # Validated by DataType.
        return [
            Decimal(index).quantize(Decimal(1).scaleb(-dtype.scale))
            for index in range(count)
        ]
    raise ValueError(
        f"Cannot synthesize values for business-key column {column.name!r} "
        f"with type {dtype}; add a supported data type or declared code domain"
    )


def expression_values(expression: str, count: int, seed: int | None) -> list[str]:
    """Build a small candidate domain for an N/L pattern expression."""
    tokens_by_pattern = _parse_expression(expression)

    rng = random.Random(seed)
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


def _parse_expression(expression: str) -> list[list[str]]:
    patterns = [pattern.strip() for pattern in expression.split("||")]
    if not patterns or any(not pattern for pattern in patterns):
        raise ValueError(f"Invalid domain expression: {expression!r}")
    tokens_by_pattern: list[list[str]] = []
    for pattern in patterns:
        tokens = re.findall(r"N|L|[A-Z]", pattern)
        if "".join(tokens) != pattern:
            raise ValueError(f"Unsupported token in domain expression {expression!r}")
        tokens_by_pattern.append(tokens)
    return tokens_by_pattern


def expression_domain_capacity(expression: str) -> int:
    """Return the number of values represented by an N/L expression."""
    capacity = 0
    for tokens in _parse_expression(expression):
        pattern_capacity = 1
        for token in tokens:
            pattern_capacity *= 10 if token == "N" else 26 if token == "L" else 1
        capacity += pattern_capacity
    return capacity


def expression_domain_value(
    expression: str, index: Any, seed: int | None = None
) -> Any:
    """Build a Spark expression mapping an index to a unique N/L pattern value."""
    from pyspark.sql import functions as F

    patterns = _parse_expression(expression)
    if (
        len(patterns) == 1
        and all(token == "N" or token.isalpha() for token in patterns[0])
        and _expression_radix(patterns[0]) > (1 << 63) - 1
        and "L" not in patterns[0]
    ):
        # Large numeric domains (notably codigo_operacion) exceed Spark's
        # signed-long range. Format the ordinal as a zero-padded decimal string
        # instead of expanding it into per-digit arithmetic or a huge literal.
        tokens = patterns[0]
        digit_count = tokens.count("N")
        offset = F.lit(seed or 0).cast("decimal(38,0)")
        decimal_index = index.cast("decimal(38,0)") + offset
        if digit_count <= 37:
            decimal_index = F.pmod(
                decimal_index,
                F.lit(10**digit_count).cast("decimal(38,0)"),
            )
        digits = F.lpad(decimal_index.cast("string"), digit_count, "0")
        parts = []
        digit_position = 1
        token_position = 0
        while token_position < len(tokens):
            token = tokens[token_position]
            if token == "N":
                run_end = token_position
                while run_end < len(tokens) and tokens[run_end] == "N":
                    run_end += 1
                run_length = run_end - token_position
                parts.append(F.substring(digits, digit_position, run_length))
                digit_position += run_length
                token_position = run_end
            else:
                parts.append(F.lit(token))
                token_position += 1
        return F.concat(*parts)

    capacities: list[int] = []
    for tokens in patterns:
        capacity = 1
        for token in tokens:
            capacity *= 10 if token == "N" else 26 if token == "L" else 1
        capacities.append(capacity)

    # Reduce the seed in Python, then use decimal intermediates so adding it to
    # a signed-long index (including xxhash64 output) cannot overflow in Spark.
    capacity = sum(capacities)
    decimal_capacity = F.lit(str(capacity)).cast("decimal(38,0)")
    decimal_seed = F.lit(str((seed or 0) % capacity)).cast("decimal(38,0)")
    index = F.pmod(
        index.cast("decimal(38,0)") + decimal_seed,
        decimal_capacity,
    ).cast("long")
    offset = 0
    value = F.lit(None).cast("string")
    for tokens, capacity in zip(patterns, capacities):
        pattern_index = index - _spark_long_literal(offset)
        pattern_value = F.concat(
            *(
                F.substring(
                    F.lit("0123456789" if token == "N" else "ABCDEFGHIJKLMNOPQRSTUVWXYZ"),
                    (
                        F.pmod(
                            F.floor(
                                pattern_index
                                / _spark_long_literal(
                                    _expression_radix(tokens[position + 1 :])
                                )
                            ).cast("long"),
                            F.lit(10 if token == "N" else 26),
                        )
                        + 1
                    ).cast("int"),
                    1,
                )
                if token in {"N", "L"}
                else F.lit(token)
                for position, token in enumerate(tokens)
            )
        )
        value = F.when(
            (index >= _spark_long_literal(offset))
            & (index < _spark_long_literal(offset + capacity)),
            pattern_value,
        ).otherwise(value)
        offset += capacity
    return value


def _spark_long_literal(value: int):
    """Create a Spark Connect-compatible signed 64-bit integer literal."""
    return F.lit(str(value)).cast("long")


def _expression_radix(tokens: list[str]) -> int:
    radix = 1
    for token in tokens:
        radix *= 10 if token == "N" else 26 if token == "L" else 1
    return radix


def column_domain(
    column: ColumnDefinition,
    row_count: int,
    seed: int | None,
    is_business_key: bool,
) -> list[Any] | None:
    values: list[str | None] = [value.code for value in column.domain]
    if column.domain_expr:
        expression_count = max(256, row_count * 2) if is_business_key else 256
        values.extend(expression_values(column.domain_expr, expression_count, seed))
    if not values:
        return None
    if column.nullable:
        values.append(None)
    return list(dict.fromkeys(values))


def literal_domain(values: list[Any], column: ColumnDefinition) -> Any:
    sql_type = type_to_spark_type(column.dtype, column.name)
    return F.array(*(F.lit(value).cast(sql_type) for value in values))


def random_value(
    column: ColumnDefinition,
    row_count: int,
    seed: int | None,
    has_fproceso_column: bool,
) -> Any:
    random_value = F.rand(seed)
    dtype = column.dtype
    if dtype.kind == "string":
        prefix = column.name[: max(1, (column.length or 32) - 6)]
        value = F.concat(
            F.lit(f"{prefix}_"),
            F.lpad((F.floor(random_value * 100_000)).cast("string"), 5, "0"),
        )
    elif dtype.kind == "integer":
        if column.name == "fproceso":
            value = (
                (F.floor(random_value * 27) + 2000) * 100
                + F.floor(F.rand(None if seed is None else seed + 1) * 12)
                + 1
            )
        else:
            value = F.floor(random_value * 1_000_001)
    elif dtype.kind == "floating":
        value = random_value * 1_000_000
    elif dtype.kind == "boolean":
        value = random_value >= F.lit(0.5)
    elif dtype.kind in ("timestamp", "date"):
        if column.name == "fecha_hora" and has_fproceso_column:
            fproceso = F.col("fproceso").cast("int")
            year = F.floor(fproceso / 100).cast("int")
            month_number = F.pmod(fproceso, F.lit(100)).cast("int")
            first_day = F.make_date(year, month_number, F.lit(1))
            days = F.dayofmonth(F.last_day(first_day))
            date_value = F.date_add(
                first_day,
                F.floor(random_value * days).cast("int"),
            )
            if dtype.kind == "timestamp":
                value = F.to_timestamp(
                    F.concat(
                        F.date_format(date_value, "yyyy-MM-dd"),
                        F.lit(" "),
                        F.lpad(
                            F.floor(
                                F.rand(None if seed is None else seed + 1) * 24
                            ).cast("string"),
                            2,
                            "0",
                        ),
                        F.lit(":"),
                        F.lpad(
                            F.floor(
                                F.rand(None if seed is None else seed + 2) * 60
                            ).cast("string"),
                            2,
                            "0",
                        ),
                        F.lit(":00"),
                    )
                )
            else:
                value = date_value
        elif dtype.kind == "timestamp":
            value = F.from_unixtime(F.floor(random_value * 1_000_000_000) + 946684800)
        else:
            value = F.date_add(
                F.lit(dt.date(2000, 1, 1)),
                F.floor(random_value * 13_000).cast("int"),
            )
    else:
        raise ValueError(
            f"Cannot synthesize values for {column.name!r} with type {dtype}; "
            "add a supported data type or declared code domain"
        )

    value = value.cast(type_to_spark_type(column.dtype, column.name))
    if column.length is not None and (dtype.kind == "string"):
        value = F.substring(value, -column.length, column.length)
    if column.nullable:
        value = F.when(
            F.rand(None if seed is None else seed + 3) < 0.05, F.lit(None)
        ).otherwise(value)
    return value
