import importlib
import os
import unittest
from dataclasses import replace
from unittest.mock import Mock, patch

import duckdb
from datamodel.tables.registry import get_table_definition
from fastapi import HTTPException

queries_module = importlib.import_module("api.routes.queries")
duckdb_query_module = importlib.import_module("api.queries.duckdb_query")


def mock_connection():
    connection = Mock()
    connection.execute.return_value.description = []
    connection.execute.return_value.fetchall.return_value = []
    return connection


class IcebergApiTests(unittest.TestCase):
    def setUp(self):
        self.storage = {
            "endpoint": "https://s3.example.test:9000",
            "aws_access_key_id": "access-key",
            "aws_secret_access_key": "secret-key",
            "region": "test-region",
        }
        self.enterContext(patch.object(duckdb_query_module, "load_env_file"))
        self.enterContext(
            patch.object(
                duckdb_query_module,
                "get_s3_storage_options",
                return_value=self.storage,
            )
        )
        self.enterContext(patch.dict(os.environ, {}, clear=True))

    def test_duckdb_query_uses_parameterized_filters(self):
        connection = mock_connection()
        connection.execute.return_value.description = [("holder_id",)]
        connection.execute.return_value.fetchall.return_value = [("O'Reilly",)]
        query = duckdb_query_module.DuckDBQuery()
        with patch.object(
            duckdb_query_module.duckdb, "connect", return_value=connection
        ):
            self.assertIs(query.connect(), connection)
            rows, columns, _ = query.query(
                table_name='risk"table',
                namespace='custom"namespace',
                column_values={"holder_id": "O'Reilly"},
                fields=['holder"id'],
                limit=5,
            )
            query.query(
                table_name='risk"table',
                namespace='custom"namespace',
                column_values={"holder_id": "O'Reilly"},
                fields=['holder"id'],
                limit=5,
            )
            query.close()

        sql, parameters = connection.execute.call_args.args
        self.assertIn('SELECT "holder""id"', sql)
        self.assertIn('FROM iceberg_catalog."custom""namespace"."risk""table"', sql)
        self.assertNotIn("iceberg_scan", sql)
        self.assertIn('"holder_id" = ? LIMIT ?', sql)
        self.assertEqual(parameters, ["O'Reilly", 5])
        connection.execute.assert_any_call("INSTALL iceberg")
        connection.execute.assert_any_call("LOAD iceberg")
        connection.execute.assert_any_call(
            "ATTACH 's3://lakehouse/iceberg' AS iceberg_catalog ("
            "TYPE iceberg, URI 'http://127.0.0.1:8181', "
            "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', READ_ONLY)"
        )
        self.assertEqual(connection.execute.call_count, 6)
        connection.close.assert_called_once()
        self.assertEqual(columns, ["holder_id"])
        self.assertEqual(rows, [("O'Reilly",)])

    def test_duckdb_query_can_return_the_full_result_without_a_limit(self):
        connection = mock_connection()
        query = duckdb_query_module.DuckDBQuery()
        with patch.object(
            duckdb_query_module.duckdb, "connect", return_value=connection
        ):
            try:
                query.query(
                    table_name="operaciones_titular",
                    column_values={"fproceso": 202603},
                    fields=None,
                    limit=None,
                )
            finally:
                query.close()

        sql = connection.execute.call_args.args[0]
        self.assertIn('SELECT * FROM iceberg_catalog."exposed"."operaciones_titular"', sql)
        self.assertNotIn("LIMIT", sql)
        self.assertEqual(connection.execute.call_args.args[1], [202603])

    def test_duckdb_query_lists_actual_tables_in_a_namespace(self):
        connection = mock_connection()
        connection.execute.return_value.fetchall.return_value = [
            ("exposed", "existing_table"),
            ("exposed", "another_table"),
        ]
        query = duckdb_query_module.DuckDBQuery()
        with patch.object(
            duckdb_query_module.duckdb, "connect", return_value=connection
        ):
            try:
                tables = query.list_tables("exposed")
            finally:
                query.close()

        self.assertEqual(tables, ["existing_table", "another_table"])
        sql, parameters = connection.execute.call_args.args
        self.assertIn("FROM information_schema.tables", sql)
        self.assertIn("table_catalog = 'iceberg_catalog'", sql)
        self.assertIn("AND table_schema = ?", sql)
        self.assertEqual(parameters, ["exposed"])

    def test_duckdb_lists_tables_from_the_attached_catalog(self):
        connection = duckdb.connect()
        connection.execute("ATTACH ':memory:' AS iceberg_catalog")
        connection.execute("CREATE SCHEMA iceberg_catalog.exposed")
        connection.execute(
            "CREATE TABLE iceberg_catalog.exposed.actual_table (id INTEGER)"
        )
        query = duckdb_query_module.DuckDBQuery()
        query._connection = connection

        try:
            self.assertEqual(query.list_tables("exposed"), ["actual_table"])
        finally:
            query.close()

    def test_duckdb_lists_qualified_tables_across_catalog_namespaces(self):
        connection = duckdb.connect()
        connection.execute("ATTACH ':memory:' AS iceberg_catalog")
        connection.execute("CREATE SCHEMA iceberg_catalog.exposed")
        connection.execute("CREATE SCHEMA iceberg_catalog.raw")
        connection.execute(
            "CREATE TABLE iceberg_catalog.exposed.legacy_table (id INTEGER)"
        )
        connection.execute(
            "CREATE TABLE iceberg_catalog.raw.current_table (id INTEGER)"
        )
        query = duckdb_query_module.DuckDBQuery()
        query._connection = connection

        try:
            self.assertEqual(
                query.list_tables(),
                ["exposed.legacy_table", "raw.current_table"],
            )
        finally:
            query.close()

    def test_configure_duckdb_s3_uses_project_storage_settings(self):
        connection = mock_connection()
        duckdb_query_module.DuckDBQuery._configure_s3(connection)

        sql, parameters = connection.execute.call_args.args
        self.assertIn("URL_STYLE 'path', USE_SSL true", sql)
        self.assertEqual(
            parameters,
            ["access-key", "secret-key", "test-region", "s3.example.test:9000"],
        )

    def test_rest_catalog_uses_environment_configuration_and_quotes_literals(self):
        connection = mock_connection()
        query = duckdb_query_module.DuckDBQuery()
        with (
            patch.dict(
                os.environ,
                {
                    "ICEBERG_CATALOG_URI": "http://catalog's:8181",
                    "ICEBERG_WAREHOUSE": "s3://bucket's/custom",
                },
            ),
            patch.object(
                duckdb_query_module.duckdb, "connect", return_value=connection
            ),
        ):
            try:
                query.query("operaciones_titular", {"fproceso": 202603}, None, None)
            finally:
                query.close()

        setup_sql = [call.args[0] for call in connection.execute.call_args_list]
        attach_sql = next(sql for sql in setup_sql if sql.startswith("ATTACH"))
        self.assertIn("ATTACH 's3://bucket''s/custom'", attach_sql)
        self.assertIn("URI 'http://catalog''s:8181'", attach_sql)

    def test_rest_catalog_warehouse_defaults_to_configured_bucket(self):
        connection = mock_connection()
        query = duckdb_query_module.DuckDBQuery()
        with (
            patch.dict(os.environ, {"ICEBERG_CATALOG_BUCKET": "custom-bucket"}),
            patch.object(
                duckdb_query_module.duckdb, "connect", return_value=connection
            ),
        ):
            try:
                query.query("operaciones_titular", {"fproceso": 202603}, None, None)
            finally:
                query.close()

        setup_sql = [call.args[0] for call in connection.execute.call_args_list]
        self.assertTrue(
            any("ATTACH 's3://custom-bucket/iceberg'" in sql for sql in setup_sql)
        )

    def test_failed_catalog_attachment_closes_connection_and_can_retry(self):
        failed_connection = mock_connection()
        failed_connection.execute.side_effect = [None, None, None, RuntimeError("REST")]
        connection = mock_connection()
        query = duckdb_query_module.DuckDBQuery()
        with patch.object(
            duckdb_query_module.duckdb,
            "connect",
            side_effect=[failed_connection, connection],
        ):
            with self.assertRaisesRegex(RuntimeError, "REST"):
                query.query("operaciones_titular", {"fproceso": 202603}, None, None)
            try:
                query.query("operaciones_titular", {"fproceso": 202603}, None, None)
            finally:
                query.close()

        failed_connection.close.assert_called_once()
        self.assertEqual(connection.execute.call_count, 5)
        connection.close.assert_called_once()

    def test_query_routes_to_duckdb_and_returns_format_specific_filter(self):
        definition = replace(get_table_definition("operaciones_titular"), format="iceberg")
        native_rows = [(202603, "US123456789")]
        native_columns = ["fproceso", "holder_id"]
        with (
            patch.object(
                queries_module, "require_table_definition", return_value=definition
            ),
            patch.object(
                queries_module.iceberg_rest_catalog,
                "list_tables",
                return_value=["exposed.operaciones_titular"],
            ),
            patch.object(
                queries_module.duckdb_query,
                "query",
                return_value=(native_rows, native_columns, 0.012),
            ) as duckdb_query,
        ):
            response = queries_module.execute_query(
                "operaciones_titular", ["fproceso"], ["202603"], None, 20
            )

        duckdb_query.assert_called_once_with(
            table_name="operaciones_titular",
            namespace="exposed",
            column_values={"fproceso": 202603},
            fields=None,
            limit=20,
        )
        self.assertEqual(response.iceberg_filter, "fproceso == 202603")
        self.assertEqual(
            response.rows, [{"fproceso": 202603, "holder_id": "US123456789"}]
        )

    def test_query_rejects_unregistered_table(self):
        with (
            patch.object(queries_module, "require_table_definition"),
            patch.object(
                queries_module.iceberg_rest_catalog,
                "list_tables",
                return_value=["exposed.operaciones_titular"],
            ),
            patch.object(
                queries_module.duckdb_query,
                "query",
                side_effect=duckdb.CatalogException("Table does not exist"),
            ),
            self.assertRaises(HTTPException) as raised,
        ):
            queries_module.execute_query(
                "operaciones_titular", ["fproceso"], ["202603"], None, 20
            )

        self.assertEqual(raised.exception.status_code, 404)
        self.assertIn("not registered", raised.exception.detail)

    def test_query_reports_invalid_columns_and_values_as_validation_errors(self):
        for error in (
            duckdb.BinderException("Unknown column"),
            duckdb.ConversionException("Invalid value"),
        ):
            with (
                self.subTest(error=error),
                patch.object(queries_module, "require_table_definition"),
                patch.object(
                    queries_module.iceberg_rest_catalog,
                    "list_tables",
                    return_value=["exposed.operaciones_titular"],
                ),
                patch.object(queries_module.duckdb_query, "query", side_effect=error),
                self.assertRaises(HTTPException) as raised,
            ):
                queries_module.execute_query(
                    "operaciones_titular", ["fproceso"], ["202603"], ["unknown"], 20
                )

            self.assertEqual(raised.exception.status_code, 422)
            self.assertEqual(raised.exception.detail, str(error))

    def test_query_rejects_tables_outside_exposed_before_definition_lookup(self):
        with (
            patch.object(
                queries_module.iceberg_rest_catalog,
                "list_tables",
                return_value=["exposed.operaciones_titular"],
            ),
            patch.object(queries_module, "require_table_definition") as definition,
            patch.object(queries_module.duckdb_query, "query") as duckdb_query,
            self.assertRaises(HTTPException) as raised,
        ):
            queries_module.execute_query(
                "raw.operaciones_titular", ["fproceso"], ["202603"], None, 20
            )

        self.assertEqual(raised.exception.status_code, 404)
        definition.assert_not_called()
        duckdb_query.assert_not_called()


if __name__ == "__main__":
    unittest.main()
