"""Helper functions for Spark-native synthetic data generation."""

from __future__ import annotations

import datetime as dt
import random
import re
import string
from decimal import Decimal
from enum import Enum
from typing import Any

import pyarrow as pa
from pyspark.sql import functions as F

from commons.datamodel.definitions import ColumnDefinition
from commons.datamodel.sql import arrow_type_to_spark_type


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
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        prefix = column.name[: max(1, (column.length or 32) - 6)]
        values = [f"{prefix}_{index:05d}" for index in range(count)]
        if column.length is not None:
            values = [value[-column.length :] for value in values]
        return values
    if pa.types.is_integer(dtype):
        if column.name == "month":
            return [
                (2000 + index // 12) * 100 + (index % 12) + 1 for index in range(count)
            ]
        return list(range(count))
    if pa.types.is_floating(dtype):
        return [float(index) for index in range(count)]
    if pa.types.is_boolean(dtype):
        return [False, True][:count]
    if pa.types.is_timestamp(dtype):
        start = dt.datetime(2000, 1, 1)
        return [start + dt.timedelta(seconds=index) for index in range(count)]
    if pa.types.is_date(dtype):
        start = dt.date(2000, 1, 1)
        return [start + dt.timedelta(days=index) for index in range(count)]
    if pa.types.is_fixed_size_binary(dtype):
        width = dtype.byte_width
        return [index.to_bytes(width, "big") for index in range(count)]
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return [
            index.to_bytes(max(1, (count.bit_length() + 7) // 8), "big")
            for index in range(count)
        ]
    if pa.types.is_decimal(dtype):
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
    patterns = [pattern.strip() for pattern in expression.split("||")]
    if not patterns or any(not pattern for pattern in patterns):
        raise ValueError(f"Invalid domain expression: {expression!r}")
    tokens_by_pattern: list[list[str]] = []
    for pattern in patterns:
        tokens = re.findall(r"N|L|[A-Z]", pattern)
        if "".join(tokens) != pattern:
            raise ValueError(f"Unsupported token in domain expression {expression!r}")
        tokens_by_pattern.append(tokens)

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


def column_domain(
    column: ColumnDefinition,
    row_count: int,
    seed: int | None,
    is_business_key: bool,
) -> list[Any] | None:
    values = [value.code for value in column.domain]
    if column.domain_expr:
        expression_count = max(256, row_count * 2) if is_business_key else 256
        values.extend(expression_values(column.domain_expr, expression_count, seed))
    if not values:
        return None
    if column.nullable:
        values.append(None)
    return list(dict.fromkeys(values))


def literal_domain(values: list[Any], column: ColumnDefinition) -> Any:
    sql_type = arrow_type_to_spark_type(column.dtype, column.name)
    return F.array(*(F.lit(value).cast(sql_type) for value in values))


def random_value(
    column: ColumnDefinition,
    row_count: int,
    seed: int | None,
    has_month_column: bool,
) -> Any:
    random_value = F.rand(seed)
    dtype = column.dtype
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        prefix = column.name[: max(1, (column.length or 32) - 6)]
        value = F.concat(
            F.lit(f"{prefix}_"),
            F.lpad((F.floor(random_value * 100_000)).cast("string"), 5, "0"),
        )
    elif pa.types.is_integer(dtype):
        if column.name == "month":
            value = (
                (F.floor(random_value * 27) + 2000) * 100
                + F.floor(F.rand(None if seed is None else seed + 1) * 12)
                + 1
            )
        else:
            value = F.floor(random_value * 1_000_001)
    elif pa.types.is_floating(dtype):
        value = random_value * 1_000_000
    elif pa.types.is_boolean(dtype):
        value = random_value >= F.lit(0.5)
    elif pa.types.is_timestamp(dtype) or pa.types.is_date(dtype):
        if column.name == "date_time" and has_month_column:
            month = F.col("month").cast("int")
            year = F.floor(month / 100).cast("int")
            month_number = F.pmod(month, F.lit(100)).cast("int")
            first_day = F.make_date(year, month_number, F.lit(1))
            days = F.dayofmonth(F.last_day(first_day))
            date_value = F.date_add(
                first_day,
                F.floor(random_value * days).cast("int"),
            )
            if pa.types.is_timestamp(dtype):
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
        elif pa.types.is_timestamp(dtype):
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

    value = value.cast(arrow_type_to_spark_type(column.dtype, column.name))
    if column.length is not None and (
        pa.types.is_string(dtype) or pa.types.is_large_string(dtype)
    ):
        value = F.substring(value, -column.length, column.length)
    if column.nullable:
        value = F.when(
            F.rand(None if seed is None else seed + 3) < 0.05, F.lit(None)
        ).otherwise(value)
    return value
