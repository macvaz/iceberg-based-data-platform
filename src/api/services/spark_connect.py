"""Mutate Iceberg catalog tables through the Spark Connect server."""

from __future__ import annotations

import os

import pyarrow as pa
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.connect.functions import lit

from commons.datamodel.definitions import ColumnDefinition, TableDefinition

SPARK_CATALOG = "lake"


def _quote_identifier(identifier: str) -> str:
    """Quote one Spark SQL identifier."""
    return f"`{identifier.replace('`', '``')}`"


def _qualified_table(namespace: str, table_name: str) -> str:
    """Build a fully qualified Spark catalog table identifier."""
    qualified_namespace = ".".join(
        _quote_identifier(part) for part in namespace.split(".")
    )
    return (
        f"{_quote_identifier(SPARK_CATALOG)}."
        f"{qualified_namespace}.{_quote_identifier(table_name)}"
    )


class SparkConnectTableNotFoundError(LookupError):
    """Raised when a requested Spark catalog table does not exist."""


def _spark_type(column: ColumnDefinition) -> str:
    """Convert supported Arrow primitive types to Spark SQL types."""
    dtype = column.dtype
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_int8(dtype) or pa.types.is_int16(dtype) or pa.types.is_int32(dtype):
        return "INT"
    if pa.types.is_int64(dtype):
        return "BIGINT"
    if pa.types.is_float16(dtype) or pa.types.is_float32(dtype):
        return "FLOAT"
    if pa.types.is_float64(dtype):
        return "DOUBLE"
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
    raise ValueError(f"Unsupported Spark SQL type for column {column.name!r}: {dtype}")


class SparkConnectCatalog:
    """Mutate Iceberg tables in Spark's configured REST catalog."""

    def __init__(self, connect_url: str | None = None) -> None:
        self.connect_url = connect_url or os.getenv(
            "SPARK_CONNECT_URL", "sc://localhost:15002"
        )

    def create_table(self, definition: TableDefinition, namespace: str) -> str:
        """Create a table from a definition and return its catalog location."""
        spark = SparkSession.builder.remote(self.connect_url).getOrCreate()
        catalog = _quote_identifier(SPARK_CATALOG)
        namespace_parts = namespace.split(".")
        qualified_namespace = ".".join(
            _quote_identifier(part) for part in namespace_parts
        )
        qualified_table = (
            f"{catalog}.{qualified_namespace}.{_quote_identifier(definition.name)}"
        )

        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{qualified_namespace}")

        columns = []
        for column in definition.columns:
            nullability = "" if column.nullable else " NOT NULL"
            columns.append(
                f"{_quote_identifier(column.name)} {_spark_type(column)}{nullability}"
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
        spark.sql(ddl)

        description = spark.sql(f"DESCRIBE TABLE EXTENDED {qualified_table}")
        for row in description.collect():
            values = row.asDict()
            if values.get("col_name", "").strip().lower() == "location":
                location = values.get("data_type", "").strip()
                if location:
                    return location
        raise RuntimeError(f"Spark did not return a location for {qualified_table}")

    def drop_table(self, table_name: str, namespace: str) -> None:
        """Drop a table from the configured REST catalog."""
        spark = SparkSession.builder.remote(self.connect_url).getOrCreate()
        qualified_table = _qualified_table(namespace, table_name)
        qualified_namespace = ".".join(
            _quote_identifier(part) for part in namespace.split(".")
        )
        rows = spark.sql(
            f"SHOW TABLES IN `{SPARK_CATALOG}`.{qualified_namespace}"
        ).collect()
        if not any(row.asDict().get("tableName") == table_name for row in rows):
            raise SparkConnectTableNotFoundError(
                f"Catalog table not found: {namespace}.{table_name}"
            )
        spark.sql(f"DROP TABLE {qualified_table}")

    def write(
        self,
        table_name: str,
        namespace: str,
        dataframe: DataFrame,
        mode: str = "append",
    ) -> None:
        """Write one Spark DataFrame to an existing Iceberg table."""
        if mode not in {"append", "overwrite", "create"}:
            raise ValueError(f"Unsupported write mode: {mode}")

        spark = SparkSession.builder.remote(self.connect_url).getOrCreate()
        qualified_table = _qualified_table(namespace, table_name)
        if (
            mode == "create"
            and spark.sql(
                f"SELECT 1 FROM {qualified_table}.snapshots LIMIT 1"
            ).collect()
        ):
            raise ValueError(
                f"Table already contains data: {namespace}.{table_name}; "
                "use append or overwrite"
            )

        if mode == "overwrite":
            dataframe.writeTo(qualified_table).overwrite(lit(True))
        else:
            # "create" preserves its existing semantics: reject tables with
            # snapshots, then write the initial rows as an append.
            dataframe.writeTo(qualified_table).append()


__all__ = ("SparkConnectCatalog", "SparkConnectTableNotFoundError")
