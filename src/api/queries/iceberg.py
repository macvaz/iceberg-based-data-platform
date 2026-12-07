"""Query Iceberg tables through DuckDB."""

from __future__ import annotations

import time
from typing import Any

import duckdb


class IcebergQuery:
    """Execute scalar lookups against Iceberg tables with DuckDB."""

    @staticmethod
    def quote_identifier(identifier: str) -> str:
        """Quote a SQL identifier."""
        return '"' + identifier.replace('"', '""') + '"'

    @staticmethod
    def sql_literal(value: str) -> str:
        """Quote a SQL string literal."""
        return "'" + value.replace("'", "''") + "'"

    def query(
        self,
        table: Any,
        catalog: Any,
        column_values: dict[str, object],
        fields: list[str] | None,
        limit: int,
    ):
        """Filter and project an Iceberg table, returning its Arrow result."""
        connection = duckdb.connect()
        try:
            connection.execute("INSTALL iceberg")
            connection.execute("LOAD iceberg")
            catalog.configure_duckdb_s3(connection)

            projection = (
                "*"
                if fields is None
                else ", ".join(self.quote_identifier(field) for field in fields)
            )
            conditions = " AND ".join(
                f"{self.quote_identifier(column)} = ?" for column in column_values
            )
            sql = (
                f"SELECT {projection} "
                f"FROM iceberg_scan({self.sql_literal(table.metadata_location)}) "
                f"WHERE {conditions} LIMIT ?"
            )
            parameters = [*column_values.values(), limit]

            started_at = time.perf_counter()
            result = connection.execute(sql, parameters).fetch_arrow_table()
            elapsed = time.perf_counter() - started_at
            return result, elapsed
        finally:
            connection.close()
