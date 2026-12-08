"""Query Iceberg tables through DuckDB."""

from __future__ import annotations

import threading
import time
from typing import Any

import duckdb


class IcebergQuery:
    """Execute scalar lookups against Iceberg tables with DuckDB."""

    def __init__(self) -> None:
        self._connection: Any | None = None
        self._connection_lock = threading.Lock()

    def _get_connection(self, catalog: Any):
        """Create and configure the process-wide query connection on first use."""
        if self._connection is None:
            connection = duckdb.connect()
            try:
                connection.execute("INSTALL iceberg")
                connection.execute("LOAD iceberg")
                catalog.configure_duckdb_s3(connection)
            except Exception:
                connection.close()
                raise
            self._connection = connection
        return self._connection

    def close(self) -> None:
        """Close the retained DuckDB connection."""
        with self._connection_lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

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
        limit: int | None,
    ):
        """Filter and project an Iceberg table, returning its Arrow result."""
        with self._connection_lock:
            connection = self._get_connection(catalog)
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
                f"WHERE {conditions}"
            )
            parameters = list(column_values.values())
            if limit is not None:
                sql += " LIMIT ?"
                parameters.append(limit)

            started_at = time.perf_counter()
            result = connection.sql(sql, params=parameters).to_arrow_table()
            elapsed = time.perf_counter() - started_at
            return result, elapsed
