import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import duckdb
from api.queries.duckdb_query import DuckDBQuery
from datamodel.defaults import DEFAULT_FPROCESO, DEFAULT_HOLDER_ID
from datamodel.tables.registry import get_table_definition

NOTEBOOKS = Path(__file__).resolve().parents[3] / "notebooks"


class IcebergNotebookTests(unittest.TestCase):
    def setUp(self):
        self.connection = duckdb.connect()
        self.addCleanup(self.connection.close)
        self.connection.execute("ATTACH ':memory:' AS iceberg_catalog")
        self.connection.execute('CREATE SCHEMA iceberg_catalog."bench""namespace"')
        self.connection.execute(
            f"""
            CREATE TABLE iceberg_catalog."bench""namespace".operaciones_titular AS
            SELECT * FROM (VALUES
                ({DEFAULT_FPROCESO}, '{DEFAULT_HOLDER_ID}', TIMESTAMP '2026-03-01', 'P1', 42),
                ({DEFAULT_FPROCESO}, '{DEFAULT_HOLDER_ID}', TIMESTAMP '2026-03-01', 'P1', 42),
                ({DEFAULT_FPROCESO}, 'US768685479', TIMESTAMP '2026-03-02', 'P2', 100),
                ({DEFAULT_FPROCESO}, 'US768685479', TIMESTAMP '2026-03-02', 'P2', 100),
                ({DEFAULT_FPROCESO}, 'US768685479', TIMESTAMP '2026-03-03', 'P3', 200),
                (202602, 'US768685479', TIMESTAMP '2026-02-01', 'P4', 300)
            ) AS data(
                fproceso, codigo_titular, fecha_hora, tipo_producto,
                riesgo_directo_dispuesto_total
            )
            """
        )
        self.enterContext(
            patch.dict(
                os.environ,
                {
                    "ICEBERG_CATALOG_NAMESPACE": 'bench"namespace',
                    "ICEBERG_CATALOG_BUCKET": "notebook-bucket",
                },
            )
        )
        self.enterContext(patch("commons.env.load_env_file"))
        self.enterContext(
            patch.object(DuckDBQuery, "_get_connection", return_value=self.connection)
        )

    @staticmethod
    def code_cells(name):
        notebook = json.loads((NOTEBOOKS / name).read_text())
        return [cell for cell in notebook["cells"] if cell["cell_type"] == "code"]

    @staticmethod
    def execute_cell(cell, state):
        source = "".join(cell["source"])
        # Exercise export SQL and timing-cell bodies without IPython magics.
        if source.startswith("%%"):
            source = source.split("\n", 1)[1]
        code = compile(source, f"<notebook cell {cell['id']}>", "exec")
        exec(code, state)  # noqa: S102 - Only executes version-controlled notebook code.

    def test_notebooks_have_no_legacy_readers_or_stale_results(self):
        for path in NOTEBOOKS.glob("*.ipynb"):
            with self.subTest(notebook=path.name):
                cells = self.code_cells(path.name)
                source = "\n".join("".join(cell["source"]) for cell in cells)
                for legacy in (
                    "metadata_location",
                    "iceberg_scan",
                    "configure_duckdb_s3",
                    "commons.iceberg",
                    "datamodel.tables.exposed.",
                    "to_arrow_table",
                ):
                    self.assertNotIn(legacy, source)
                if path.name == "validation_engine.ipynb":
                    self.assertIn('spark.read.parquet(', source)
                    self.assertIn("/staging/temp", source)
                    self.assertIn("spark.stop()", source)
                elif path.name == "comet_benchmark.ipynb":
                    self.assertIn(
                        "run_formulas(spark, FORMULAS_CSV, FILE_DATE)",
                        source,
                    )
                    self.assertIn("benchmark_results", source)
                    self.assertIn("spark.comet.enabled", source)
                    self.assertIn(
                        'BENCHMARK_MODE = "comet" if comet_enabled == "true" else "baseline"',
                        source,
                    )
                    self.assertNotIn('BENCHMARK_MODE = "baseline"', source)
                elif path.name in {
                    "analysis_on_ordered_datasets.ipynb",
                    "iceberg_engine_benchmark.ipynb",
                }:
                    self.assertIn("duckdb_runner.connect()", source)
                    self.assertIn("duckdb_runner.close()", source)
                if path.name == "iceberg_engine_benchmark.ipynb":
                    self.assertIn("duckdb_runner = DuckDBQuery()", source)
                    self.assertIn("duckdb_sql = (", source)
                    self.assertIn("connection.sql(duckdb_sql,", source)
                    self.assertIn("load_catalog(", source)
                    self.assertIn("polars_catalog.load_table(", source)
                    self.assertIn("pl.scan_iceberg(polars_iceberg_table)", source)
                    self.assertIn(".filter(", source)
                    self.assertIn(".select(COLUMNS)", source)
                    self.assertIn(".collect()", source)
                for cell in cells:
                    if path.name == "comet_benchmark.ipynb":
                        self.assertIsNone(cell["execution_count"])
                        self.assertEqual(cell["outputs"], [])

    def test_prepare_notebook_exports_and_compares_all_parquet_variants(self):
        cells = self.code_cells("analysis_on_ordered_datasets.ipynb")
        state = {}
        spark = Mock()
        spark.table.return_value = Mock()
        with patch(
            "jobs.catalog.spark_session.create_spark_connect_session",
            return_value=spark,
        ):
            self.execute_cell(cells[0], state)
        self.assertEqual(state["TABLE_NAME"], "operaciones_titular")
        self.assertEqual(state["FPROCESO_VALUE"], DEFAULT_FPROCESO)
        self.assertEqual(state["HOLDER_ID"], DEFAULT_HOLDER_ID)
        self.assertEqual(
            state["unordered_dataset"],
            "s3a://notebook-bucket/lab/parquet/operaciones_titular.parquet",
        )
        with tempfile.TemporaryDirectory() as directory:
            for variant in ("unordered", "ordered", "random"):
                state[f"{variant}_dataset"] = str(
                    Path(directory) / f"{variant}'s.parquet"
                )
                dataset_directory = Path(state[f"{variant}_dataset"])
                dataset_directory.mkdir()
                self.connection.execute(
                    "COPY (SELECT * FROM "
                    'iceberg_catalog."bench""namespace".operaciones_titular) TO ? '
                    "(FORMAT PARQUET)",
                    [str(dataset_directory / "part-000.parquet")],
                )
            # The notebook's DuckDB comparison cell is the fifth code cell:
            # setup, three Spark exports, then the comparison.
            self.execute_cell(cells[4], state)
            for variant in ("unordered", "ordered", "random"):
                self.assertEqual(len(state[f"{variant}_result"]), 2)

    def test_iceberg_benchmark_queries_detailed_risk_columns(self):
        state = {}
        cells = self.code_cells("iceberg_engine_benchmark.ipynb")
        with patch.dict("sys.modules", {"polars": Mock()}):
            self.execute_cell(cells[0], state)
        try:
            self.assertEqual(state["TABLE_NAME"], "operaciones_titular")
            self.assertEqual(len(state["duckdb_iceberg_lookup"]()), 2)
            column_names = {
                column.name
                for column in get_table_definition("operaciones_titular").columns
            }
            self.assertTrue(set(state["COLUMNS"]).issubset(column_names))
        finally:
            state["duckdb_runner"].close()


if __name__ == "__main__":
    unittest.main()
