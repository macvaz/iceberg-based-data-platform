"""Public Spark-native synthetic data generation API."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from commons.datamodel.definitions import TableDefinition
from commons.datamodel.sql import type_to_spark_type
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import helpers


def generate_dataframe(
    spark: SparkSession,
    definition: TableDefinition,
    row_count: int,
    field_values: Mapping[str, Iterable[Any]] | None = None,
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
    business_keys = set(definition.business_key or ())
    overridden = (declared & field_values.keys()) - business_keys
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
        name: helpers.domain_values(values) for name, values in field_values.items()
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
    key_capacities: dict[str, int] = {}
    expression_keys: dict[str, tuple[list[Any], str]] = {}
    synthetic_fproceso_keys: set[str] = set()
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
            fixed_domain = fixed_values.get(name)
            if column.domain_expr:
                static_domain: list[Any] = [value.code for value in column.domain]
                if column.nullable:
                    static_domain.append(None)
                if fixed_domain is not None and name in declared:
                    static_domain = fixed_domain + static_domain
                elif fixed_domain is not None:
                    static_domain = fixed_domain
                static_domain = list(dict.fromkeys(static_domain))
                expression_keys[name] = (static_domain, column.domain_expr)
                key_capacities[name] = len(static_domain) + helpers.expression_domain_capacity(
                    column.domain_expr
                )
                continue
            if (
                fixed_domain is None
                and not column.domain
                and column.dtype.kind == "integer"
                and column.name == "fproceso"
            ):
                synthetic_fproceso_keys.add(name)
                key_capacities[name] = group_count
                continue
            declared_domain = helpers.column_domain(
                column, group_count, seed, is_business_key=True
            )
            if fixed_domain is not None and name in declared:
                domain = fixed_domain + (declared_domain or [])
            else:
                domain = fixed_domain or declared_domain
            if domain is None:
                domain = helpers.synthetic_key_domain(column, max(group_count, 1))
                if column.nullable:
                    domain.append(None)
            key_domains[name] = list(dict.fromkeys(domain))
            key_capacities[name] = len(key_domains[name])
        combination_count = 1
        for name in definition.business_key:
            combination_count *= key_capacities[name]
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
            F.explode(F.sequence(F.lit(1), F.col("_group_size"))),
        )
        base = groups
    elif row_count:
        base = spark.range(row_count)
    else:
        # Keep the complete schema while ensuring Spark still owns the plan.
        base = spark.range(0)

    has_fproceso_column = "fproceso" in columns_by_name
    generation_order = list(definition.columns)
    if has_fproceso_column:
        generation_order.sort(key=lambda column: column.name != "fproceso")
    for index, column in enumerate(generation_order):
        sql_type = type_to_spark_type(column.dtype, column.name)
        domain = fixed_values.get(column.name)
        is_dynamic_key = (
            column.name in expression_keys
            or column.name in synthetic_fproceso_keys
        )
        if domain is None and not is_dynamic_key:
            domain = helpers.column_domain(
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
            key_capacity = key_capacities[column.name]
            key_index = definition.business_key.index(column.name)
            divisor = 1
            for later_name in definition.business_key[key_index + 1 :]:
                divisor *= key_capacities[later_name]
            key_rank = F.floor(F.col("_group_id") / F.lit(divisor))
            selected_index = F.pmod(key_rank, F.lit(key_capacity)).cast("long")
            if column.name in expression_keys:
                static_domain, expression = expression_keys[column.name]
                if static_domain:
                    value = F.when(
                        selected_index < len(static_domain),
                        F.element_at(
                            helpers.literal_domain(static_domain, column),
                            (selected_index + 1).cast("int"),
                        ),
                    ).otherwise(
                        helpers.expression_domain_value(
                            expression,
                            selected_index - len(static_domain),
                            seed,
                        )
                    )
                else:
                    value = helpers.expression_domain_value(
                        expression, selected_index, seed
                    )
            elif column.name in synthetic_fproceso_keys:
                value = (
                    (F.floor(selected_index / F.lit(12)) + F.lit(2000)) * 100
                    + F.pmod(selected_index, F.lit(12))
                    + 1
                )
            else:
                key_domain = key_domains[column.name]
                value = F.element_at(
                    helpers.literal_domain(key_domain, column),
                    (selected_index + 1).cast("int"),
                )
        elif domain is not None:
            domain = list(dict.fromkeys(domain))
            if not domain:
                raise ValueError(f"Field domain for {column.name!r} cannot be empty")
            value = F.element_at(
                helpers.literal_domain(domain, column),
                (
                    F.floor(
                        F.rand(None if seed is None else seed + index) * len(domain)
                    )
                    + 1
                ).cast("int"),
            )
        else:
            value = helpers.random_value(
                column,
                row_count,
                None if seed is None else seed + index,
                has_fproceso_column,
            )
        base = base.withColumn(column.name, value.cast(sql_type))

    return base.select(*(F.col(column.name) for column in definition.columns))


__all__ = ("generate_dataframe",)
