import importlib
import os
import unittest
from dataclasses import replace
from unittest.mock import Mock, patch

import duckdb
import pyarrow as pa
from fastapi import HTTPException

from commons.datamodel.definitions import get_table_definition

queries_module = importlib.import_module("api.routes.queries")
iceberg_query_module = importlib.import_module("api.queries.iceberg")
duckdb_query_module = importlib.import_module("api.queries.duckdb")
tables_module = importlib.import_module("api.routes.tables")


class IcebergApiTests(unittest.TestCase):
    def setUp(self):
        self.storage = {
            "endpoint": "https://s3.example.test:9000",
            "aws_access_key_id": "access-key",
            "aws_secret_access_key": "secret-key",
            "region": "test-region",
        }
        self.enterContext(patch.object(iceberg_query_module, "load_env_file"))
        self.enterContext(
            patch.object(
                iceberg_query_module,
                "get_s3_storage_options",
                return_value=self.storage,
            )
        )
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        self.enterContext(
            patch(
                "commons.iceberg.IcebergCatalog.get_catalog",
                side_effect=AssertionError("DuckDB queries must not use PyIceberg"),
            )
        )

    def test_duckdb_iceberg_query_uses_parameterized_filters(self):
        connection = Mock()
        arrow_result = pa.table({"holder_id": ["O'Reilly"]})
        connection.sql.return_value.to_arrow_table.return_value = arrow_result
        query = iceberg_query_module.IcebergQuery()
        with patch.object(
            iceberg_query_module.duckdb, "connect", return_value=connection
        ):
            self.assertIs(query.connect(), connection)
            result, _ = query.query(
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

        sql = connection.sql.call_args.args[0]
        parameters = connection.sql.call_args.kwargs["params"]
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
        self.assertEqual(connection.execute.call_count, 4)
        connection.close.assert_called_once()
        self.assertEqual(result, arrow_result)

    def test_iceberg_query_can_return_the_full_result_for_cli_comparisons(self):
        connection = Mock()
        query = iceberg_query_module.IcebergQuery()
        with patch.object(
            iceberg_query_module.duckdb, "connect", return_value=connection
        ):
            try:
                query.query(
                    table_name="aggregated_risk",
                    column_values={"month": 202603},
                    fields=None,
                    limit=None,
                )
            finally:
                query.close()

        sql = connection.sql.call_args.args[0]
        self.assertIn('SELECT * FROM iceberg_catalog."curated"."aggregated_risk"', sql)
        self.assertNotIn("LIMIT", sql)
        self.assertEqual(connection.sql.call_args.kwargs["params"], [202603])

    def test_configure_duckdb_s3_uses_project_storage_settings(self):
        connection = Mock()
        iceberg_query_module.IcebergQuery._configure_s3(connection)

        sql, parameters = connection.execute.call_args.args
        self.assertIn("URL_STYLE 'path', USE_SSL true", sql)
        self.assertEqual(
            parameters,
            ["access-key", "secret-key", "test-region", "s3.example.test:9000"],
        )

    def test_rest_catalog_uses_environment_configuration_and_quotes_literals(self):
        connection = Mock()
        query = iceberg_query_module.IcebergQuery()
        with (
            patch.dict(
                os.environ,
                {
                    "ICEBERG_CATALOG_URI": "http://catalog's:8181",
                    "ICEBERG_WAREHOUSE": "s3://bucket's/custom",
                },
            ),
            patch.object(
                iceberg_query_module.duckdb, "connect", return_value=connection
            ),
        ):
            try:
                query.query("aggregated_risk", {"month": 202603}, None, None)
            finally:
                query.close()

        sql = connection.execute.call_args.args[0]
        self.assertIn("ATTACH 's3://bucket''s/custom'", sql)
        self.assertIn("URI 'http://catalog''s:8181'", sql)

    def test_rest_catalog_warehouse_defaults_to_configured_bucket(self):
        connection = Mock()
        query = iceberg_query_module.IcebergQuery()
        with (
            patch.dict(os.environ, {"ICEBERG_CATALOG_BUCKET": "custom-bucket"}),
            patch.object(
                iceberg_query_module.duckdb, "connect", return_value=connection
            ),
        ):
            try:
                query.query("aggregated_risk", {"month": 202603}, None, None)
            finally:
                query.close()

        self.assertIn(
            "ATTACH 's3://custom-bucket/iceberg'",
            connection.execute.call_args.args[0],
        )

    def test_failed_catalog_attachment_closes_connection_and_can_retry(self):
        failed_connection = Mock()
        failed_connection.execute.side_effect = [None, None, None, RuntimeError("REST")]
        connection = Mock()
        query = iceberg_query_module.IcebergQuery()
        with patch.object(
            iceberg_query_module.duckdb,
            "connect",
            side_effect=[failed_connection, connection],
        ):
            with self.assertRaisesRegex(RuntimeError, "REST"):
                query.query("aggregated_risk", {"month": 202603}, None, None)
            try:
                query.query("aggregated_risk", {"month": 202603}, None, None)
            finally:
                query.close()

        failed_connection.close.assert_called_once()
        connection.sql.assert_called_once()
        connection.close.assert_called_once()

    def test_cli_queries_by_name_without_loading_a_pyiceberg_table(self):
        arrow_result = pa.table({"month": [202603]})
        with patch.object(duckdb_query_module, "IcebergQuery") as query_class:
            query_class.return_value.query.return_value = (arrow_result, 0.012)
            result = duckdb_query_module.DuckDBQuery().query_iceberg(
                "aggregated_risk", {"month": 202603}, ["month"], namespace="custom"
            )

        query_class.return_value.query.assert_called_once_with(
            table_name="aggregated_risk",
            namespace="custom",
            column_values={"month": 202603},
            fields=None,
            limit=None,
        )
        query_class.return_value.close.assert_called_once()
        self.assertEqual(result, (arrow_result, 0.012))

    def test_query_routes_to_iceberg_and_returns_format_specific_filter(self):
        definition = replace(get_table_definition("aggregated_risk"), format="iceberg")
        arrow_result = pa.table({"month": [202603], "holder_id": ["US123456789"]})
        with (
            patch.object(
                queries_module, "require_table_definition", return_value=definition
            ),
            patch.object(
                queries_module.iceberg_query,
                "query",
                return_value=(arrow_result, 0.012),
            ) as iceberg_query,
        ):
            response = queries_module.execute_query(
                "aggregated_risk", ["month"], ["202603"], None, 20, "custom"
            )

        iceberg_query.assert_called_once_with(
            table_name="aggregated_risk",
            namespace="custom",
            column_values={"month": 202603},
            fields=None,
            limit=20,
        )
        self.assertEqual(response.iceberg_filter, "month == 202603")
        self.assertEqual(response.rows, arrow_result.to_pylist())

    def test_query_rejects_unregistered_table_without_pyiceberg(self):
        with (
            patch.object(queries_module, "require_table_definition"),
            patch.object(
                queries_module.iceberg_query,
                "query",
                side_effect=duckdb.CatalogException("Table does not exist"),
            ),
            self.assertRaises(HTTPException) as raised,
        ):
            queries_module.execute_query(
                "aggregated_risk", ["month"], ["202603"], None, 20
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
                patch.object(queries_module.iceberg_query, "query", side_effect=error),
                self.assertRaises(HTTPException) as raised,
            ):
                queries_module.execute_query(
                    "aggregated_risk", ["month"], ["202603"], ["unknown"], 20
                )

            self.assertEqual(raised.exception.status_code, 422)
            self.assertEqual(raised.exception.detail, str(error))

    def test_iceberg_index_update_is_rejected(self):
        definition = replace(get_table_definition("aggregated_risk"), format="iceberg")
        with (
            patch.object(
                tables_module, "require_registered_table", return_value=definition
            ),
            self.assertRaises(HTTPException) as raised,
        ):
            tables_module.update_table_indexes("aggregated_risk")

        self.assertEqual(raised.exception.status_code, 422)
        self.assertIn("do not support indexes", raised.exception.detail)


if __name__ == "__main__":
    unittest.main()
