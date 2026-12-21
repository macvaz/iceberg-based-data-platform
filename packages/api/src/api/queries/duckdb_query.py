"""Query tables through DuckDB."""

from __future__ import annotations

import os
import threading
import time
from typing import Any

import duckdb
from commons.env import get_s3_storage_options, load_env_file


class DuckDBQuery:
    """Execute table queries with DuckDB."""

    def __init__(self) -> None:
        self._connection: Any | None = None
        self._connection_lock = threading.Lock()

    @staticmethod
    def _configure_s3(connection: Any) -> None:
        """Configure object-store access for DuckDB."""
        storage = get_s3_storage_options()
        endpoint_url = storage["endpoint"]
        endpoint = endpoint_url.removeprefix("http://").removeprefix("https://")
        use_ssl = endpoint_url.startswith("https://")
        connection.execute(
            "CREATE OR REPLACE SECRET iceberg_s3 ("
            "TYPE S3, KEY_ID ?, SECRET ?, REGION ?, ENDPOINT ?, "
            f"URL_STYLE 'path', USE_SSL {str(use_ssl).lower()})",
            [
                storage["aws_access_key_id"],
                storage["aws_secret_access_key"],
                storage["region"],
                endpoint,
            ],
        )

    def _get_connection(self):
        """Create and configure the process-wide query connection on first use."""
        if self._connection is None:
            load_env_file()
            uri = os.getenv("ICEBERG_CATALOG_URI", "http://127.0.0.1:8181")
            warehouse = os.getenv(
                "ICEBERG_WAREHOUSE",
                f"s3://{os.getenv('ICEBERG_CATALOG_BUCKET', 'lakehouse')}/iceberg",
            )
            connection = duckdb.connect()
            try:
                connection.execute("INSTALL iceberg")
                connection.execute("LOAD iceberg")
                self._configure_s3(connection)
                connection.execute(
                    f"ATTACH {self.sql_literal(warehouse)} AS iceberg_catalog ("
                    f"TYPE iceberg, URI {self.sql_literal(uri)}, "
                    "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', "
                    "READ_ONLY)"
                )
            except Exception:
                connection.close()
                raise
            self._connection = connection
        return self._connection

    def connect(self) -> Any:
        """Return the retained REST-catalog connection for notebook SQL queries."""
        with self._connection_lock:
            return self._get_connection()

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
        table_name: str,
        column_values: dict[str, object],
        fields: list[str] | None,
        limit: int | None,
        namespace: str = "exposed",
    ) -> tuple[list[tuple[Any, ...]], list[str], float]:
        """Filter and project a catalog table, returning native Python rows."""
        with self._connection_lock:
            connection = self._get_connection()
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
                f"FROM iceberg_catalog.{self.quote_identifier(namespace)}."
                f"{self.quote_identifier(table_name)} "
                f"WHERE {conditions}"
            )
            parameters = list(column_values.values())
            if limit is not None:
                sql += " LIMIT ?"
                parameters.append(limit)

            started_at = time.perf_counter()
            result = connection.execute(sql, parameters)
            columns = [column[0] for column in result.description]
            rows = result.fetchall()
            elapsed = time.perf_counter() - started_at
            return rows, columns, elapsed

    def list_tables(self, namespace: str | None = None) -> list[str]:
        """List tables actually present in the attached catalog.

        When a namespace is specified, return unqualified names from that
        namespace. Otherwise, return namespace-qualified names across the catalog.
        """
        with self._connection_lock:
            connection = self._get_connection()
            namespace_filter = ""
            parameters: list[str] = []
            if namespace is not None:
                namespace_filter = "AND table_schema = ? "
                parameters.append(namespace)
            rows = connection.execute(
                "SELECT table_schema, table_name "
                "FROM information_schema.tables "
                "WHERE table_catalog = 'iceberg_catalog' "
                f"{namespace_filter}"
                "ORDER BY table_schema, table_name",
                parameters,
            ).fetchall()
            if namespace is not None:
                return [row[1] for row in rows]
            return [f"{row[0]}.{row[1]}" for row in rows]
