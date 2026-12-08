import importlib
import unittest
from dataclasses import replace
from unittest.mock import Mock, patch

import pyarrow as pa
from fastapi import HTTPException

from commons.datamodel.definitions import get_table_definition

queries_module = importlib.import_module("api.routes.queries")
iceberg_query_module = importlib.import_module("api.queries.iceberg")
tables_module = importlib.import_module("api.routes.tables")


class IcebergApiTests(unittest.TestCase):
    def test_duckdb_iceberg_query_uses_parameterized_filters(self):
        connection = Mock()
        arrow_result = pa.table({"holder_id": ["O'Reilly"]})
        connection.sql.return_value.to_arrow_table.return_value = arrow_result
        catalog = Mock()
        table = type(
            "Table",
            (),
            {"metadata_location": "s3://bucket/table/metadata's.json"},
        )()

        query = iceberg_query_module.IcebergQuery()
        with patch.object(
            iceberg_query_module.duckdb, "connect", return_value=connection
        ):
            result, _ = query.query(
                table=table,
                catalog=catalog,
                column_values={"holder_id": "O'Reilly"},
                fields=['holder"id'],
                limit=5,
            )
            query.query(
                table=table,
                catalog=catalog,
                column_values={"holder_id": "O'Reilly"},
                fields=['holder"id'],
                limit=5,
            )
            query.close()

        sql = connection.sql.call_args.args[0]
        parameters = connection.sql.call_args.kwargs["params"]
        self.assertIn('SELECT "holder""id"', sql)
        self.assertIn("iceberg_scan('s3://bucket/table/metadata''s.json')", sql)
        self.assertIn('"holder_id" = ? LIMIT ?', sql)
        self.assertEqual(parameters, ["O'Reilly", 5])
        catalog.configure_duckdb_s3.assert_called_once_with(connection)
        connection.execute.assert_any_call("INSTALL iceberg")
        connection.execute.assert_any_call("LOAD iceberg")
        self.assertEqual(connection.execute.call_count, 2)
        connection.close.assert_called_once()
        self.assertEqual(result, arrow_result)

    def test_iceberg_query_can_return_the_full_result_for_cli_comparisons(self):
        connection = Mock()
        catalog = Mock()
        table = Mock(metadata_location="file:///warehouse/metadata.json")
        query = iceberg_query_module.IcebergQuery()
        with patch.object(
            iceberg_query_module.duckdb, "connect", return_value=connection
        ):
            try:
                query.query(
                    table=table,
                    catalog=catalog,
                    column_values={"month": 202603},
                    fields=None,
                    limit=None,
                )
            finally:
                query.close()

        sql = connection.sql.call_args.args[0]
        self.assertNotIn("LIMIT", sql)
        self.assertEqual(connection.sql.call_args.kwargs["params"], [202603])

    def test_query_routes_to_iceberg_and_returns_format_specific_filter(self):
        definition = replace(get_table_definition("aggregated_risk"), format="iceberg")
        arrow_result = pa.table({"month": [202603], "holder_id": ["US123456789"]})
        iceberg_table = type(
            "Table",
            (),
            {
                "schema": lambda self: type(
                    "Schema", (), {"column_names": ["month", "holder_id"]}
                )()
            },
        )()
        iceberg_catalog = type(
            "Catalog", (), {"load_table": lambda self, name: iceberg_table}
        )()

        with (
            patch.object(
                queries_module, "require_registered_table", return_value=definition
            ),
            patch.object(
                queries_module,
                "get_catalog",
                return_value=iceberg_catalog,
            ),
            patch.object(
                queries_module.iceberg_query,
                "query",
                return_value=(arrow_result, 0.012),
            ) as iceberg_query,
        ):
            response = queries_module.execute_query(
                "aggregated_risk", ["month"], ["202603"], None, 20
            )

        iceberg_query.assert_called_once_with(
            table=iceberg_table,
            catalog=iceberg_catalog,
            column_values={"month": 202603},
            fields=None,
            limit=20,
        )
        self.assertEqual(response.iceberg_filter, "month == 202603")
        self.assertEqual(response.rows, arrow_result.to_pylist())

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
