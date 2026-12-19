"""Generate Spark SQL DDL from shared table definitions."""

from __future__ import annotations

from commons.datamodel.definitions import TableDefinition
from commons.datamodel.types import DataType


def type_to_spark_type(dtype: DataType, column_name: str = "value") -> str:
    """Convert a supported project type to its Spark SQL type."""
    if dtype.kind == "array":
        if dtype.element_type is None:
            raise ValueError(f"Array type for column {column_name!r} has no element type")
        return f"ARRAY<{type_to_spark_type(dtype.element_type, column_name)}>"
    if dtype.kind == "boolean":
        return "BOOLEAN"
    if dtype.kind == "integer":
        return "BIGINT" if dtype.bit_width == 64 else "INT"
    if dtype.kind == "floating":
        return "DOUBLE" if dtype.bit_width == 64 else "FLOAT"
    if dtype.kind == "string":
        return "STRING"
    if dtype.kind == "binary":
        return "BINARY"
    if dtype.kind == "timestamp":
        return "TIMESTAMP_LTZ" if dtype.timezone is not None else "TIMESTAMP_NTZ"
    if dtype.kind == "date":
        return "DATE"
    if dtype.kind == "decimal":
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
            f"{type_to_spark_type(column.dtype, column.name)}{nullability}"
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


__all__ = ("create_table_ddl", "type_to_spark_type")
