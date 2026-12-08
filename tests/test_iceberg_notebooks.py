import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import duckdb

from api.queries.iceberg import IcebergQuery

NOTEBOOKS = Path(__file__).resolve().parents[1] / "notebooks"


class IcebergNotebookTests(unittest.TestCase):
    def setUp(self):
        self.connection = duckdb.connect()
        self.addCleanup(self.connection.close)
        self.connection.execute("ATTACH ':memory:' AS iceberg_catalog")
        self.connection.execute('CREATE SCHEMA iceberg_catalog."bench""namespace"')
        self.connection.execute(
            """
            CREATE TABLE iceberg_catalog."bench""namespace".aggregated_risk AS
            SELECT * FROM (VALUES
                (202603, 'ES00000029B', TIMESTAMP '2026-03-01', 'P1', 42),
                (202603, 'ES00000029B', TIMESTAMP '2026-03-01', 'P1', 42),
                (202603, 'US768685479', TIMESTAMP '2026-03-02', 'P2', 100),
                (202603, 'US768685479', TIMESTAMP '2026-03-02', 'P2', 100),
                (202603, 'US768685479', TIMESTAMP '2026-03-03', 'P3', 200),
                (202602, 'US768685479', TIMESTAMP '2026-02-01', 'P4', 300)
            ) AS data(month, holder_id, date_time, product_type, d_drawn_total)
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
            patch.object(IcebergQuery, "_get_connection", return_value=self.connection)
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
                ):
                    self.assertNotIn(legacy, source)
                self.assertIn("iceberg_query.connect()", source)
                self.assertIn("iceberg_query.close()", source)
                if path.name == "prepare_parquet_datasets.ipynb":
                    for legacy in ("pyiceberg", "commons.iceberg", "load_table"):
                        self.assertNotIn(legacy, source)
                for cell in cells:
                    self.assertIsNone(cell["execution_count"])
                    self.assertEqual(cell["outputs"], [])

    def test_prepare_notebook_exports_and_compares_all_parquet_variants(self):
        cells = self.code_cells("prepare_parquet_datasets.ipynb")
        state = {}
        self.execute_cell(cells[0], state)
        self.assertEqual(
            state["unordered_dataset"],
            "s3://notebook-bucket/staging/parquet/aggregated_risk.parquet",
        )
        with tempfile.TemporaryDirectory() as directory:
            for variant in ("unordered", "ordered", "random"):
                state[f"{variant}_dataset"] = str(
                    Path(directory) / f"{variant}'s.parquet"
                )
            for cell in cells[1:]:
                self.execute_cell(cell, state)

            for variant in ("unordered", "ordered", "random"):
                self.assertEqual(state[f"{variant}_result"].num_rows, 2)
                self.assertEqual(
                    self.connection.execute(
                        "SELECT count(*) FROM read_parquet(?)",
                        [state[f"{variant}_dataset"]],
                    ).fetchone()[0],
                    6,
                )

    def test_comparison_notebook_uses_independent_pyiceberg_and_duckdb_reads(self):
        import polars as pl

        iceberg_table = object()
        all_rows = pl.from_arrow(
            self.connection.sql(
                'SELECT * FROM iceberg_catalog."bench""namespace".aggregated_risk'
            ).to_arrow_table()
        ).lazy()
        state = {}
        with (
            patch(
                "commons.iceberg.IcebergCatalog.load_table",
                return_value=iceberg_table,
            ),
            patch("polars.scan_iceberg", return_value=all_rows) as scan_iceberg,
        ):
            for cell in self.code_cells("time_comparison_iceberg.ipynb"):
                self.execute_cell(cell, state)

        self.assertEqual(state["duckdb_result"].num_rows, 3)
        self.assertEqual(state["duckdb_result"].column_names, state["COLUMNS"])
        self.assertEqual(state["polars_result"].height, 3)
        self.assertEqual(state["polars_result"].columns, state["COLUMNS"])
        scan_iceberg.assert_called_with(iceberg_table)
        polars_source = "\n".join(
            "".join(cell["source"])
            for cell in self.code_cells("time_comparison_iceberg.ipynb")
        )
        self.assertIn("pl.scan_iceberg(pyiceberg_table)", polars_source)
        self.assertNotIn("pl.from_arrow", polars_source)
        self.assertNotIn(
            "duckdb_iceberg_lookup()",
            state["polars_iceberg_lookup"].__code__.co_names,
        )
        self.assertIn("operator", state["duckdb_profile"])
        self.assertNotIn("LIMIT", state["duckdb_query"])


if __name__ == "__main__":
    unittest.main()
