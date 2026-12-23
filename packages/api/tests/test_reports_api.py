import importlib
import unittest
from unittest.mock import Mock, patch

import duckdb
from fastapi import HTTPException

reports_module = importlib.import_module("api.routes.reports")
duckdb_query_module = importlib.import_module("api.queries.duckdb_query")


class ReportsApiTests(unittest.TestCase):
    def test_detailed_report_query_uses_parameterized_holder_and_period(self):
        connection = Mock()
        connection.execute.return_value.description = [("fproceso",), ("codigo_titular",)]
        connection.execute.return_value.fetchall.return_value = [(202603, "H1")]
        query = duckdb_query_module.DuckDBQuery()

        with patch.object(query, "_get_connection", return_value=connection):
            rows, columns, _ = query.query_report(202603, "H1", "detailed")

        sql, parameters = connection.execute.call_args.args
        self.assertIn('SELECT * FROM iceberg_catalog."exposed"."operaciones_titular"', sql)
        self.assertIn('"fproceso" = ? AND "codigo_titular" = ?', sql)
        self.assertEqual(parameters, [202603, "H1"])
        self.assertEqual(rows, [(202603, "H1")])
        self.assertEqual(columns, ["fproceso", "codigo_titular"])

    def test_aggregated_report_sums_all_amounts_by_risk_dimensions(self):
        connection = Mock()
        connection.execute.return_value.description = [("fproceso",), ("riesgo_directo_dispuesto_total",)]
        connection.execute.return_value.fetchall.return_value = [(202603, 100)]
        query = duckdb_query_module.DuckDBQuery()

        with patch.object(query, "_get_connection", return_value=connection):
            rows, columns, _ = query.query_report(202603, "H1", "aggregated")

        sql, parameters = connection.execute.call_args.args
        self.assertIn('SUM("riesgo_directo_dispuesto_total")', sql)
        self.assertIn('SUM("riesgo_indirecto_no_dispuesto")', sql)
        self.assertIn('"situacion_operacion"', sql)
        self.assertIn('GROUP BY "fproceso", "codigo_titular"', sql)
        self.assertEqual(parameters, [202603, "H1"])
        self.assertEqual(rows, [(202603, 100)])
        self.assertEqual(columns, ["fproceso", "riesgo_directo_dispuesto_total"])

    def test_report_query_rejects_unknown_type(self):
        query = duckdb_query_module.DuckDBQuery()

        with self.assertRaisesRegex(ValueError, "report_type"):
            query.query_report(202603, "H1", "summary")

    def test_report_route_returns_rows_and_report_metadata(self):
        with patch.object(
            reports_module.duckdb_query,
            "query_report",
            return_value=([(202603, "H1", 45)], ["fproceso", "codigo_titular", "amount"], 0.01),
        ) as query_report:
            response = reports_module.holder_report("H1", 202603, "aggregated")

        query_report.assert_called_once_with(202603, "H1", "aggregated")
        self.assertEqual(response.row_count, 1)
        self.assertEqual(response.report_type, "aggregated")
        self.assertEqual(response.rows, [{"fproceso": 202603, "codigo_titular": "H1", "amount": 45}])

    def test_report_route_maps_missing_table_to_not_found(self):
        with (
            patch.object(
                reports_module.duckdb_query,
                "query_report",
                side_effect=duckdb.CatalogException("missing table"),
            ),
            self.assertRaises(HTTPException) as raised,
        ):
            reports_module.holder_report("H1", 202603, "detailed")

        self.assertEqual(raised.exception.status_code, 404)


if __name__ == "__main__":
    unittest.main()
