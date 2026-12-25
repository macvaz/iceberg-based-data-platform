"""Manage Iceberg tables through a Spark Connect session."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from commons.datamodel.definitions import TableDefinition
from commons.datamodel.sql import create_table_ddl
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import lit

from jobs.catalog.spark_session import create_spark_connect_session

SPARK_CATALOG = "iceberg_catalog"
logger = logging.getLogger(__name__)


def _quote_identifier(identifier: str) -> str:
    """Quote one Spark SQL identifier."""
    return f"`{identifier.replace('`', '``')}`"


def _quote_string(value: str) -> str:
    """Quote one Spark SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def _qualified_table(namespace: str, table_name: str) -> str:
    """Build a fully qualified Spark catalog table identifier."""
    qualified_namespace = ".".join(
        _quote_identifier(part) for part in namespace.split(".")
    )
    return (
        f"{_quote_identifier(SPARK_CATALOG)}."
        f"{qualified_namespace}.{_quote_identifier(table_name)}"
    )


def _table_location(spark: SparkSession, qualified_table: str) -> str:
    """Return the catalog location for a fully qualified table."""
    description = spark.sql(f"DESCRIBE TABLE EXTENDED {qualified_table}")
    for row in description.collect():
        values = row.asDict()
        if values.get("col_name", "").strip().lower() == "location":
            location = values.get("data_type", "").strip()
            if location:
                return location
    raise RuntimeError(f"Spark did not return a location for {qualified_table}")


class CatalogTableNotFoundError(LookupError):
    """Raised when a requested Spark catalog table does not exist."""


class SparkCatalog:
    """Create, inspect, drop, and write Iceberg tables using a Spark session."""

    def __init__(self, spark: SparkSession | None = None) -> None:
        """Use an existing session, or lazily connect to the Spark server."""
        self._spark = spark

    @property
    def spark(self) -> SparkSession:
        """Return this catalog's Spark session."""
        if self._spark is None:
            self._spark = create_spark_connect_session(
                app_name="iceberg-catalog-management"
            )
        return self._spark

    def create_table(self, definition: TableDefinition, namespace: str) -> str:
        """Create a table from a definition and return its catalog location."""
        spark = self.spark
        catalog = _quote_identifier(SPARK_CATALOG)
        qualified_namespace = ".".join(
            _quote_identifier(part) for part in namespace.split(".")
        )
        qualified_table = (
            f"{catalog}.{qualified_namespace}.{_quote_identifier(definition.name)}"
        )

        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{qualified_namespace}")
        spark.sql(create_table_ddl(definition, namespace, catalog=SPARK_CATALOG))

        return _table_location(spark, qualified_table)

    def table_exists(self, table_name: str, namespace: str) -> bool:
        """Return whether a table exists in the configured REST catalog."""
        return self.spark.catalog.tableExists(_qualified_table(namespace, table_name))

    def drop_table(self, table_name: str, namespace: str) -> None:
        """Drop a table from the configured REST catalog."""
        spark = self.spark
        qualified_table = _qualified_table(namespace, table_name)
        qualified_namespace = ".".join(
            _quote_identifier(part) for part in namespace.split(".")
        )
        rows = spark.sql(
            f"SHOW TABLES IN `{SPARK_CATALOG}`.{qualified_namespace}"
        ).collect()
        if not any(row.asDict().get("tableName") == table_name for row in rows):
            raise CatalogTableNotFoundError(
                f"Catalog table not found: {namespace}.{table_name}"
            )
        spark.sql(f"DROP TABLE {qualified_table}")

    def drop_tables(self, namespace: str) -> tuple[str, ...]:
        """Drop every table and its data in a namespace."""
        spark = self.spark
        qualified_namespace = ".".join(
            _quote_identifier(part) for part in namespace.split(".")
        )
        rows = spark.sql(
            f"SHOW TABLES IN `{SPARK_CATALOG}`.{qualified_namespace}"
        ).collect()
        table_names = tuple(
            row.asDict()["tableName"]
            for row in rows
            if row.asDict().get("tableName")
        )
        for table_name in table_names:
            spark.sql(f"DROP TABLE {_qualified_table(namespace, table_name)} PURGE")
        return table_names

    def delete_table_rows(self, table_name: str, namespace: str) -> None:
        """Delete table rows without rewriting files or cleaning S3 data."""
        qualified_table = _qualified_table(namespace, table_name)
        if not self.table_exists(table_name, namespace):
            raise CatalogTableNotFoundError(
                f"Catalog table not found: {namespace}.{table_name}"
            )
        self.spark.sql(f"DELETE FROM {qualified_table} WHERE TRUE")

    def truncate_table(self, table_name: str, namespace: str) -> None:
        """Remove rows and attempt orphan cleanup without dropping the table."""
        qualified_table = _qualified_table(namespace, table_name)
        if not self.table_exists(table_name, namespace):
            raise CatalogTableNotFoundError(
                f"Catalog table not found: {namespace}.{table_name}"
            )
        spark = self.spark
        cutoff = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
        spark.sql(f"DELETE FROM {qualified_table} WHERE TRUE")

        spark.sql(
            f"CALL {_quote_identifier(SPARK_CATALOG)}.system.rewrite_data_files("
            f"table => {_quote_string(f'{namespace}.{table_name}')}, "
            "options => map('min-input-files', '1', "
            "'delete-file-threshold', '1'))"
        )

        table_identifier = _quote_string(f"{namespace}.{table_name}")
        spark.sql(
            f"CALL {_quote_identifier(SPARK_CATALOG)}.system.expire_snapshots("
            f"table => {table_identifier}, "
            f"older_than => TIMESTAMP {_quote_string(cutoff)}, "
            "retain_last => 1)"
        )

        orphan_cutoff = (datetime.now(UTC) - timedelta(days=3)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        orphan_location = _table_location(spark, qualified_table)
        if orphan_location.startswith("s3://"):
            orphan_location = f"s3a://{orphan_location[len('s3://') :]}"
        try:
            spark.sql(
                f"CALL {_quote_identifier(SPARK_CATALOG)}.system.remove_orphan_files("
                f"table => {table_identifier}, "
                f"older_than => TIMESTAMP {_quote_string(orphan_cutoff)}, "
                f"location => {_quote_string(orphan_location)}, "
                "equal_schemes => map('s3a', 's3'))"
            )
        except Exception:
            logger.warning(
                "Truncation completed for %s.%s, but orphan-file cleanup failed",
                namespace,
                table_name,
                exc_info=True,
            )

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

        spark = self.spark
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
            # "create" rejects existing snapshots, then writes initial rows.
            dataframe.writeTo(qualified_table).append()


__all__ = ("CatalogTableNotFoundError", "SparkCatalog")
