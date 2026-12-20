import unittest
from unittest.mock import Mock, patch

from jobs.cli import main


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

    @patch("jobs.cli.SparkCatalog")
    def test_drop_table_uses_default_namespace(self, catalog_type):
        result = main(["drop-table", "events"])

        self.assertEqual(result, 0)
        catalog_type.return_value.drop_table.assert_called_once_with(
            "events", "curated"
        )

    @patch("jobs.cli.generate_and_write")
    def test_generate_data_passes_generation_options(self, generate_and_write):
        result = main(
            [
                "generate-data",
                "aggregated_risk",
                "--row-count",
                "250",
                "--mode",
                "overwrite",
                "--seed",
                "7",
                "--month",
                "202603",
            ]
        )
        self.assertEqual(result, 0)
        generate_and_write.assert_called_once_with(
            "aggregated_risk",
            row_count=250,
            namespace="curated",
            mode="overwrite",
            seed=7,
            month=202603,
        )

    @patch("jobs.cli.upload_fixed_width_file_to_staging")
    @patch("jobs.cli.generate_fixed_width_file")
    def test_generate_fixed_width_passes_counts_seed_and_path(
        self, generate_file, upload_file
    ):
        generate_file.return_value = 5
        upload_file.return_value = "s3://lakehouse/staging/module-i.txt"

        result = main(
            [
                "generate-fixed-width",
                "/tmp/module-i.txt",
                "--detail-count",
                "DI001=3",
                "--detail-count",
                "DI003=1",
                "--seed",
                "7",
            ]
        )

        self.assertEqual(result, 0)
        generate_file.assert_called_once_with(
            "/tmp/module-i.txt",
            detail_counts={"DI001": 3, "DI003": 1},
            seed=7,
        )
        upload_file.assert_called_once_with("/tmp/module-i.txt")

    @patch("jobs.cli.generate_and_merge")
    def test_merge_generates_rows_with_default_month(self, generate_and_merge):
        result = main(["merge", "aggregated_risk", "--seed", "7"])

        self.assertEqual(result, 0)
        generate_and_merge.assert_called_once_with(
            "aggregated_risk",
            namespace="curated",
            seed=7,
            month=None,
        )

    @patch("jobs.cli.generate_and_merge")
    def test_merge_accepts_namespace_and_month(self, generate_and_merge):
        result = main(
            [
                "merge",
                "aggregated_risk",
                "--namespace",
                "analytics",
                "--month",
                "202604",
            ]
        )

        self.assertEqual(result, 0)
        generate_and_merge.assert_called_once_with(
            "aggregated_risk",
            namespace="analytics",
            seed=None,
            month=202604,
        )


if __name__ == "__main__":
    unittest.main()
