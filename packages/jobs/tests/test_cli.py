import unittest
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import Mock, patch

from jobs.cli import _table_definitions_by_namespace, main


class EtlCliTests(unittest.TestCase):
    @patch("jobs.cli.submit_validation")
    def test_validation_subcommand_submits_formula_csv(self, submit_validation):
        submit_validation.return_value = 0
        result = main(["validation", "formulas.csv"])

        self.assertEqual(result, 0)
        submit_validation.assert_called_once_with(["formulas.csv"])

    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli.get_table_definition")
    def test_create_table_resolves_definition_and_namespace(
        self, get_definition, catalog_type
    ):
        definition = Mock()
        get_definition.return_value = definition
        catalog_type.return_value.create_table.return_value = "s3://bucket/events"

        result = main(["create-table", "events", "--namespace", "analytics"])

        self.assertEqual(result, 0)
        get_definition.assert_called_once_with("events")
        catalog_type.return_value.create_table.assert_called_once_with(
            definition, "analytics"
        )

    def test_table_definitions_use_their_package_namespace(self):
        definitions = _table_definitions_by_namespace()

        self.assertEqual(
            {(namespace, definition.name) for namespace, definition in definitions},
            {
                ("raw", "DI001"),
                ("raw", "DI002"),
                ("raw", "DI003"),
                ("modeled", "resultado_validaciones"),
                ("exposed", "riesgo_agregado"),
            },
        )

    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli._table_definitions_by_namespace")
    def test_create_tables_skips_existing_and_continues(
        self, discover_definitions, catalog_type
    ):
        existing = Mock(name="existing")
        existing.name = "DI001"
        missing = Mock(name="missing")
        missing.name = "DI002"
        discover_definitions.return_value = (("raw", existing), ("raw", missing))
        catalog = catalog_type.return_value
        catalog.table_exists.side_effect = (True, False)
        catalog.create_table.return_value = "s3://bucket/DI002"
        output = StringIO()

        with redirect_stdout(output):
            result = main(["sync_tables"])

        self.assertEqual(result, 0)
        catalog.table_exists.assert_any_call("DI001", "raw")
        catalog.table_exists.assert_any_call("DI002", "raw")
        catalog.create_table.assert_called_once_with(missing, "raw")
        self.assertIn("raw.DI001 already exists; skipping", output.getvalue())
        self.assertIn("Created raw.DI002 at s3://bucket/DI002", output.getvalue())

    @patch("jobs.cli.SparkCatalog")
    def test_drop_table_uses_default_namespace(self, catalog_type):
        result = main(["drop-table", "events"])

        self.assertEqual(result, 0)
        catalog_type.return_value.drop_table.assert_called_once_with(
            "events", "modeled"
        )

    @patch("jobs.cli.generate_and_write")
    def test_generate_data_passes_generation_options(self, generate_and_write):
        result = main(
            [
                "generate-data",
                "riesgo_agregado",
                "--row-count",
                "250",
                "--mode",
                "overwrite",
                "--seed",
                "7",
                "--fproceso",
                "202603",
            ]
        )
        self.assertEqual(result, 0)
        generate_and_write.assert_called_once_with(
            "riesgo_agregado",
            row_count=250,
            namespace="modeled",
            mode="overwrite",
            seed=7,
            fproceso=202603,
        )

    @patch("jobs.cli.load_env_file")
    @patch("jobs.cli.generate_fixed_width_file")
    def test_generate_fixed_width_loads_environment_and_passes_options(
        self, generate_file, load_environment
    ):
        generate_file.return_value = (
            "s3://lakehouse/staging/input/entidad/1234/modulo_i/"
        )

        result = main(
            [
                "generate-fixed-width",
                "--entity",
                "1234",
                "--module",
                "I",
                "--records",
                "10",
                "--seed",
                "7",
            ]
        )

        self.assertEqual(result, 0)
        load_environment.assert_called_once_with()
        generate_file.assert_called_once_with(
            "I",
            entity="1234",
            risk_records=10,
            seed=7,
        )

    @patch("jobs.cli.ingest_module_i")
    def test_ingest_passes_module_source_namespace_and_mode(self, ingest):
        ingest.return_value = {"DI001": 1, "DI002": 3, "DI003": 2}

        result = main(
            [
                "ingest",
                "s3://bucket/module_i.txt",
                "--module",
                "I",
                "--namespace",
                "analytics",
                "--mode",
                "overwrite",
            ]
        )

        self.assertEqual(result, 0)
        ingest.assert_called_once_with(
            "s3://bucket/module_i.txt",
            namespace="analytics",
            mode="overwrite",
        )

    @patch("jobs.cli.ingest_module_i")
    def test_ingest_module_i_legacy_alias_is_supported(self, ingest):
        ingest.return_value = {"DI002": 3}

        result = main(["ingest-module-i", "module_i.txt"])

        self.assertEqual(result, 0)
        ingest.assert_called_once_with(
            "module_i.txt",
            namespace="modeled",
            mode="append",
        )

    @patch("jobs.cli.generate_and_merge")
    def test_merge_generates_rows_with_default_fproceso(self, generate_and_merge):
        result = main(["merge", "riesgo_agregado", "--seed", "7"])

        self.assertEqual(result, 0)
        generate_and_merge.assert_called_once_with(
            "riesgo_agregado",
            namespace="modeled",
            seed=7,
            fproceso=None,
        )

    @patch("jobs.cli.generate_and_merge")
    def test_merge_accepts_namespace_and_fproceso(self, generate_and_merge):
        result = main(
            [
                "merge",
                "riesgo_agregado",
                "--namespace",
                "analytics",
                "--fproceso",
                "202604",
            ]
        )

        self.assertEqual(result, 0)
        generate_and_merge.assert_called_once_with(
            "riesgo_agregado",
            namespace="analytics",
            seed=None,
            fproceso=202604,
        )


if __name__ == "__main__":
    unittest.main()
