"""Spark-native synthetic data generation driven by table definitions."""

from __future__ import annotations

import datetime as dt
import random
import re
import string
from collections.abc import Iterable, Mapping
from decimal import Decimal
from enum import Enum
from typing import Any

import pyarrow as pa
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commons.datamodel.definitions import ColumnDefinition, TableDefinition

FieldValues = Mapping[str, Iterable[Any]]


def _spark_type(column: ColumnDefinition) -> str:
    dtype = column.dtype
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_integer(dtype):
        return "BIGINT" if dtype.bit_width == 64 else "INT"
    if pa.types.is_floating(dtype):
        return "DOUBLE" if dtype.bit_width == 64 else "FLOAT"
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "STRING"
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return "BINARY"
    if pa.types.is_fixed_size_binary(dtype):
        return "BINARY"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMP_LTZ" if dtype.tz is not None else "TIMESTAMP_NTZ"
    if pa.types.is_date(dtype):
        return "DATE"
    if pa.types.is_decimal(dtype):
        return f"DECIMAL({dtype.precision},{dtype.scale})"
    raise ValueError(f"Unsupported Spark SQL type for column {column.name!r}: {dtype}")


def _domain_values(values: Iterable[Any]) -> list[Any]:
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


def _synthetic_key_domain(column: ColumnDefinition, count: int) -> list[Any]:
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


def _expression_values(expression: str, count: int, seed: int | None) -> list[str]:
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


def _column_domain(
    column: ColumnDefinition,
    row_count: int,
    seed: int | None,
    is_business_key: bool,
) -> list[Any] | None:
    values = [value.code for value in column.domain]
    if column.domain_expr:
        expression_count = max(256, row_count * 2) if is_business_key else 256
        values.extend(_expression_values(column.domain_expr, expression_count, seed))
    if not values:
        return None
    if column.nullable:
        values.append(None)
    return list(dict.fromkeys(values))


def _literal_domain(values: list[Any], column: ColumnDefinition) -> Any:
    sql_type = _spark_type(column)
    return F.array(*(F.lit(value).cast(sql_type) for value in values))


def _random_value(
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

    value = value.cast(_spark_type(column))
    if column.length is not None and (
        pa.types.is_string(dtype) or pa.types.is_large_string(dtype)
    ):
        value = F.substring(value, -column.length, column.length)
    if column.nullable:
        value = F.when(
            F.rand(None if seed is None else seed + 3) < 0.05, F.lit(None)
        ).otherwise(value)
    return value


def generate_dataframe(
    spark: SparkSession,
    definition: TableDefinition,
    row_count: int,
    field_values: FieldValues | None = None,
    seed: int | None = None,
) -> DataFrame:
    """Build a Spark DataFrame of synthetic records without collecting rows."""
    if isinstance(row_count, bool) or not isinstance(row_count, int) or row_count < 0:
        raise ValueError("row_count must be zero or greater")
    field_values = field_values or {}
    declared = {
        column.name
        for column in definition.columns
        if column.domain or column.domain_expr
    }
    overridden = declared & field_values.keys()
    if overridden:
        raise ValueError(
            "Cannot override declared column domains or expressions: "
            + ", ".join(sorted(overridden))
        )
    columns_by_name = {column.name: column for column in definition.columns}
    unknown = field_values.keys() - columns_by_name.keys()
    if unknown:
        raise ValueError(f"Unknown field values: {', '.join(sorted(unknown))}")
    fixed_values = {
        name: _domain_values(values) for name, values in field_values.items()
    }
    for name, values in fixed_values.items():
        column = columns_by_name[name]
        if not column.nullable and any(value is None for value in values):
            raise ValueError(
                f"Non-nullable field {name!r} cannot have null in its domain"
            )

    group_count = 0
    records_per_key = definition.records_per_business_key
    key_domains: dict[str, list[Any]] = {}
    if records_per_key is not None and definition.business_key and row_count:
        min_records = records_per_key - 2
        max_records = records_per_key + 2
        if row_count < min_records:
            raise ValueError(
                f"row_count must be at least {min_records} to satisfy the "
                "business-key group size"
            )
        group_count = (row_count + max_records - 1) // max_records
        for name in definition.business_key:
            column = columns_by_name[name]
            domain = fixed_values.get(name) or _column_domain(
                column, group_count, seed, is_business_key=True
            )
            if domain is None:
                domain = _synthetic_key_domain(column, max(group_count, 1))
                if column.nullable:
                    domain.append(None)
            key_domains[name] = list(dict.fromkeys(domain))
        capacities = [len(key_domains[name]) for name in definition.business_key]
        combination_count = 1
        for capacity in capacities:
            combination_count *= capacity
        if combination_count < group_count:
            raise ValueError(
                "Not enough unique business-key combinations for the requested "
                f"row_count ({combination_count} available, {group_count} required)"
            )

        groups = spark.range(group_count).withColumnRenamed("id", "_group_id")
        base_group_size, larger_group_count = divmod(row_count, group_count)
        group_size = (
            F.lit(base_group_size)
            + F.when(F.col("_group_id") < larger_group_count, F.lit(1)).otherwise(
                F.lit(0)
            )
        ).cast("long")
        groups = groups.withColumn("_group_size", group_size).withColumn(
            "_row_in_group",
            F.explode(F.sequence(F.lit(0), F.col("_group_size") - 1)),
        )
        base = groups
    elif row_count:
        base = spark.range(row_count)
    else:
        # Keep the complete schema while ensuring Spark still owns the plan.
        base = spark.range(0)

    has_month_column = "month" in columns_by_name
    generation_order = list(definition.columns)
    if has_month_column:
        generation_order.sort(key=lambda column: column.name != "month")
    for index, column in enumerate(generation_order):
        sql_type = _spark_type(column)
        domain = fixed_values.get(column.name)
        if domain is None:
            domain = _column_domain(
                column,
                row_count,
                None if seed is None else seed + index,
                column.name in definition.business_key,
            )

        if (
            records_per_key is not None
            and definition.business_key
            and column.name in definition.business_key
            and row_count
        ):
            key_domain = key_domains[column.name]
            key_index = definition.business_key.index(column.name)
            divisor = 1
            for later_name in definition.business_key[key_index + 1 :]:
                divisor *= len(key_domains[later_name])
            key_rank = F.floor(F.col("_group_id") / F.lit(divisor))
            selected_index = F.pmod(key_rank, F.lit(len(key_domain))).cast("int") + 1
            value = F.element_at(_literal_domain(key_domain, column), selected_index)
        elif domain is not None:
            domain = list(dict.fromkeys(domain))
            if not domain:
                raise ValueError(f"Field domain for {column.name!r} cannot be empty")
            value = F.element_at(
                _literal_domain(domain, column),
                (
                    F.floor(
                        F.rand(None if seed is None else seed + index) * len(domain)
                    )
                    + 1
                ).cast("int"),
            )
        else:
            value = _random_value(
                column,
                row_count,
                None if seed is None else seed + index,
                has_month_column,
            )
        base = base.withColumn(column.name, value.cast(sql_type))

    return base.select(*(F.col(column.name) for column in definition.columns))


__all__ = ("FieldValues", "generate_dataframe")
