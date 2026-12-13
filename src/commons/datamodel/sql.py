"""Generate Spark SQL DDL from shared table definitions."""

from __future__ import annotations

import pyarrow as pa

from commons.datamodel.definitions import TableDefinition


def arrow_type_to_spark_type(dtype: pa.DataType, column_name: str = "value") -> str:
    """Convert a supported PyArrow type to its Spark SQL type."""
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_integer(dtype):
        return "BIGINT" if dtype.bit_width == 64 else "INT"
    if pa.types.is_floating(dtype):
        return "DOUBLE" if dtype.bit_width == 64 else "FLOAT"
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "STRING"
    if (
        pa.types.is_binary(dtype)
        or pa.types.is_large_binary(dtype)
        or pa.types.is_fixed_size_binary(dtype)
    ):
        return "BINARY"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMP_LTZ" if dtype.tz is not None else "TIMESTAMP_NTZ"
    if pa.types.is_date(dtype):
        return "DATE"
    if pa.types.is_decimal(dtype):
        return f"DECIMAL({dtype.precision},{dtype.scale})"
    raise ValueError(f"Unsupported Spark SQL type for column {column_name!r}: {dtype}")


def _quote_identifier(identifier: str) -> str:
    """Quote one Spark SQL identifier."""
    return f"`{identifier.replace('`', '``')}`"


def create_table_ddl(
    definition: TableDefinition,
    namespace: str,
    catalog: str,
) -> str:
    """Create a Spark SQL statement for an Iceberg table definition."""
    qualified_namespace = ".".join(
        _quote_identifier(part) for part in namespace.split(".")
    )
    qualified_table = (
        f"{_quote_identifier(catalog)}."
        f"{qualified_namespace}.{_quote_identifier(definition.name)}"
    )
    columns = []
    for column in definition.columns:
        nullability = "" if column.nullable else " NOT NULL"
        columns.append(
            f"{_quote_identifier(column.name)} "
            f"{arrow_type_to_spark_type(column.dtype, column.name)}{nullability}"
        )

    ddl = (
        f"CREATE TABLE IF NOT EXISTS {qualified_table} "
        f"({', '.join(columns)}) USING iceberg"
    )
    if definition.partition_columns:
        partitions = ", ".join(
            _quote_identifier(column) for column in definition.partition_columns
        )
        ddl += f" PARTITIONED BY ({partitions})"
    return ddl


__all__ = ("arrow_type_to_spark_type", "create_table_ddl")
