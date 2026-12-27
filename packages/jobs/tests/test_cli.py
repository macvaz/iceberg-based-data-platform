import unittest
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from io import StringIO
from unittest.mock import Mock, patch

from datamodel.modules.registry import get_module_definition
from datamodel.tables.registry import get_table_definition
from jobs.cli import (
    MODULE_VALIDATION_FORMULAS,
    _table_definitions_by_namespace,
    collect_main,
    drop_tables_main,
    main,
    prepare_declarations_main,
    reports_main,
)


class EtlCliTests(unittest.TestCase):
    @patch("jobs.cli.generate_report")
    def test_reports_command_forwards_holder_period_and_type(self, generate_report):
        generate_report.return_value = (
            "s3a://lakehouse/staging/reports/H1-202603-aggregated.report.parquet"
        )

        result = main(["reports", "202603", "H1", "aggregated"])

        self.assertEqual(result, 0)
        generate_report.assert_called_once_with(202603, "H1", "aggregated")

    def test_reports_command_restricts_report_type(self):
        with self.assertRaises(SystemExit):
            main(["reports", "202603", "H1", "summary"])

    @patch("jobs.cli.load_env_file")
    @patch("jobs.cli.generate_report")
    def test_standalone_reports_command_loads_environment_and_dispatches(
        self, generate_report, load_environment
    ):
        generate_report.return_value = "local/report.parquet"

        self.assertEqual(reports_main(["202603", "H1", "detailed"]), 0)

        load_environment.assert_called_once_with()
        generate_report.assert_called_once_with(202603, "H1", "detailed")

    @patch("jobs.cli.submit_validation")
    def test_validate_modules_subcommand_uses_module_formula_csv(
        self, submit_validation
    ):
        submit_validation.return_value = 0
        result = main(["validate-modules", "--date", "20261224"])

        self.assertEqual(result, 0)
        submit_validation.assert_called_once_with(
            [
                str(MODULE_VALIDATION_FORMULAS),
                "--date",
                "20261224",
                "--application",
                "crg",
            ]
        )

    def test_validate_modules_does_not_accept_formula_csv_argument(self):
        with self.assertRaises(SystemExit):
            main(["validate-modules", "formulas.csv", "--date", "20261224"])

    def test_aggregate_risk_command_is_not_available(self):
        with self.assertRaises(SystemExit):
            main(["aggregate-risk"])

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

    @patch("jobs.cli.consolidate_module", return_value={})
    def test_consolidate_module_passes_namespaces(self, consolidate):
        self.assertEqual(
            main(
                [
                    "consolidate",
                    "--date",
                    "20260320",
                    "--module",
                    "Modulo_I",
                    "--source-namespace",
                    "staging.raw",
                    "--target-namespace",
                    "analytics",
                ]
            ),
            0,
        )
        consolidate.assert_called_once_with(
            file_date="20260320",
            module=get_module_definition("module_i"),
            source_namespace="staging.raw",
            target_namespace="analytics",
        )

    def test_consolidate_requires_a_valid_date(self):
        for argv in (
            ["consolidate", "--module", "Modulo_I"],
            ["consolidate", "--module", "Modulo_I", "--date", "20260230"],
        ):
            with self.subTest(argv=argv), self.assertRaises(SystemExit):
                main(argv)

    def test_consolidate_requires_a_registered_module(self):
        for module_args in ([], ["--module", "unknown"]):
            with (
                self.subTest(module_args=module_args),
                patch("jobs.cli.consolidate_module") as consolidate,
                self.assertRaises(SystemExit) as raised,
            ):
                main(["consolidate", "--date", "20260320", *module_args])
            self.assertEqual(raised.exception.code, 2)
            consolidate.assert_not_called()

    @patch("jobs.cli.consolidate_module", return_value={})
    def test_consolidate_passes_the_selected_module(self, consolidate):
        with redirect_stderr(StringIO()) as errors:
            self.assertEqual(
                main(["consolidate", "--date", "20260320", "--module", "Modulo_A1"]),
                0,
            )

        self.assertEqual(errors.getvalue(), "")
        consolidate.assert_called_once_with(
            file_date="20260320",
            module=get_module_definition("module_a1"),
            source_namespace="raw",
            target_namespace=None,
        )

    @patch("jobs.cli.consolidate_module")
    def test_consolidate_rejects_application_that_does_not_match_module(self, consolidate):
        with self.assertRaisesRegex(ValueError, "belongs to application crg, not gtr"):
            main(
                [
                    "consolidate",
                    "--date",
                    "20260320",
                    "--module",
                    "Modulo_I",
                    "--application",
                    "gtr",
                ]
            )

        consolidate.assert_not_called()

    def test_table_definitions_use_their_yaml_namespace(self):
        definitions = _table_definitions_by_namespace()

        self.assertEqual(
            {(namespace, definition.name) for namespace, definition in definitions},
            {
                ("raw", "di001"),
                ("raw", "di002"),
                ("raw", "di003"),
                ("raw", "gtr21"),
                ("exposed", "operaciones_titular"),
            },
        )
        for _, definition in definitions:
            self.assertIs(definition, get_table_definition(definition.name))

    @patch("jobs.cli.load_env_file")
    @patch("jobs.cli.consolidate_module", return_value={})
    def test_consolidation_uses_defaults_and_loads_environment(
        self, consolidate, load_environment
    ):
        self.assertEqual(
            main(["consolidate", "--date", "20260320", "--module", "Modulo_I"]),
            0,
        )
        load_environment.assert_called_once_with()
        consolidate.assert_called_once_with(
            file_date="20260320",
            module=get_module_definition("module_i"),
            source_namespace="raw",
            target_namespace=None,
        )

    @patch(
        "jobs.cli.sys.argv",
        [
            "jobs",
            "consolidate",
            "--date",
            "20260320",
            "--module",
            "Modulo_A1",
            "--application",
            "gtr",
            "--source-namespace",
            "staging.raw",
            "--target-namespace",
            "analytics",
        ],
    )
    @patch("jobs.cli.consolidate_module", return_value={})
    def test_consolidation_forwards_command_line_options(self, consolidate):
        self.assertEqual(main(), 0)
        consolidate.assert_called_once_with(
            file_date="20260320",
            module=get_module_definition("module_a1"),
            source_namespace="staging.raw",
            target_namespace="analytics",
        )

    @patch(
        "jobs.cli.consolidate_module",
        return_value={
            "analytics.operaciones_titular": Mock(),
            "analytics.other": Mock(),
        },
    )
    def test_consolidation_prints_actual_destinations(self, consolidate):
        with redirect_stdout(StringIO()) as output:
            self.assertEqual(
                main(["consolidate", "--date", "20260320", "--module", "Modulo_I"]),
                0,
            )
        self.assertIn(
            "Merged validated data into analytics.operaciones_titular",
            output.getvalue(),
        )
        self.assertIn("Merged validated data into analytics.other", output.getvalue())

    @patch("jobs.etls.consolidate.SparkCatalog")
    def test_consolidation_rejects_unconfigured_module_before_spark(self, catalog):
        with self.assertRaisesRegex(
            ValueError, "Consolidation not supported.*Modulo_A1"
        ):
            main(["consolidate", "--date", "20260320", "--module", "Modulo_A1"])
        catalog.assert_not_called()

    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli._table_definitions_by_namespace")
    def test_create_tables_skips_existing_and_continues(
        self, discover_definitions, catalog_type
    ):
        existing = Mock(name="existing")
        existing.name = "di001"
        missing = Mock(name="missing")
        missing.name = "di002"
        discover_definitions.return_value = (("raw", existing), ("raw", missing))
        catalog = catalog_type.return_value
        catalog.table_exists.side_effect = (True, False)
        catalog.create_table.return_value = "s3://bucket/di002"
        output = StringIO()

        with redirect_stdout(output):
            result = main(["sync_tables"])

        self.assertEqual(result, 0)
        catalog.table_exists.assert_any_call("di001", "raw")
        catalog.table_exists.assert_any_call("di002", "raw")
        catalog.create_table.assert_called_once_with(missing, "raw")
        self.assertIn("raw.di001 already exists; skipping", output.getvalue())
        self.assertIn("Created raw.di002 at s3://bucket/di002", output.getvalue())

    @patch("jobs.cli.SparkCatalog")
    def test_drop_table_uses_default_namespace(self, catalog_type):
        result = main(["drop-table", "events"])

        self.assertEqual(result, 0)
        catalog_type.return_value.drop_table.assert_called_once_with(
            "events", "modeled"
        )

    @patch("jobs.cli.SparkCatalog")
    def test_drop_tables_drops_catalog_tables_in_namespace(
        self, catalog_type
    ):
        catalog_type.return_value.drop_tables.return_value = ("di001", "di002")
        output = StringIO()

        with redirect_stdout(output):
            result = main(["drop-tables", "raw"])

        self.assertEqual(result, 0)
        catalog_type.return_value.drop_tables.assert_called_once_with("raw")
        self.assertIn("Dropped raw.di001", output.getvalue())
        self.assertIn("Dropped raw.di002", output.getvalue())

    def test_drop_tables_requires_namespace(self):
        with self.assertRaises(SystemExit):
            main(["drop-tables"])

    @patch("jobs.cli.load_env_file")
    @patch("jobs.cli.SparkCatalog")
    def test_standalone_drop_tables_loads_environment_and_drops_namespace_tables(
        self, catalog_type, load_environment
    ):
        catalog_type.return_value.drop_tables.return_value = ()

        self.assertEqual(drop_tables_main(["raw"]), 0)

        load_environment.assert_called_once_with()
        catalog_type.return_value.drop_tables.assert_called_once_with("raw")

    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli._table_definitions_by_namespace")
    def test_truncate_only_truncates_definitions_in_requested_namespace(
        self, discover_definitions, catalog_type
    ):
        raw_definition = Mock()
        raw_definition.name = "di001"
        modeled_definition = Mock()
        modeled_definition.name = "result"
        discover_definitions.return_value = (
            ("raw", raw_definition),
            ("modeled", modeled_definition),
        )
        output = StringIO()

        with redirect_stdout(output):
            result = main(["truncate", "raw"])

        self.assertEqual(result, 0)
        catalog_type.return_value.truncate_table.assert_called_once_with("di001", "raw")
        self.assertIn(
            "Truncated and cleaned data files for raw.di001", output.getvalue()
        )

    def test_truncate_requires_namespace(self):
        with self.assertRaises(SystemExit):
            main(["truncate"])

    def test_truncate_raw_command_is_not_available(self):
        with self.assertRaises(SystemExit):
            main(["truncate-raw", "raw"])

    @patch("jobs.cli.generate_and_write")
    def test_generate_data_passes_generation_options(self, generate_and_write):
        result = main(
            [
                "generate-data",
                "operaciones_titular",
                "--row-count",
                "250",
                "--mode",
                "overwrite",
                "--fproceso",
                "202603",
            ]
        )
        self.assertEqual(result, 0)
        generate_and_write.assert_called_once_with(
            "operaciones_titular",
            row_count=250,
            namespace="modeled",
            mode="overwrite",
            fproceso=202603,
        )

    @patch("jobs.cli.load_env_file")
    @patch("jobs.cli.generate_fixed_width_file")
    def test_generate_fixed_width_loads_environment_and_passes_options(
        self, generate_file, load_environment
    ):
        generate_file.return_value = (
            "s3://lakehouse/staging/input/20261224/E1234-MODULEi-S7.txt"
        )

        result = main(
            [
                "generate-fixed-width",
                "--entity",
                "1234",
                "--module",
                "I",
                "--date",
                "20261224",
                "--submission",
                "7",
                "--records",
                "10",
                "--wrong-records",
                "3",
            ]
        )

        self.assertEqual(result, 0)
        load_environment.assert_called_once_with()
        generate_file.assert_called_once_with(
            "I",
            entity="1234",
            file_date="20261224",
            submission=7,
            risk_records=10,
            wrong_records=3,
        )

    @patch("jobs.cli.prepare_declarations")
    def test_declarations_command_forwards_source_date_and_output(self, load):
        load.return_value = "custom/output.parquet"

        result = main(
            [
                "collect",
                "--source",
                "input/",
                "--date",
                "20261224",
                "--module",
                "Modulo_I",
                "--output",
                "custom/output.parquet",
            ]
        )

        self.assertEqual(result, 0)
        load.assert_called_once_with(
            "input/",
            module_definition=get_module_definition("module_i"),
            file_date="20261224",
            output_path="custom/output.parquet",
        )

    @patch("jobs.cli.load_env_file")
    @patch("jobs.cli.prepare_declarations")
    def test_standalone_collect_command_uses_cli_options(
        self, load, load_environment
    ):
        load.return_value = "staging/temp/20261224/CRG/Modulo_I/declaraciones.parquet"

        result = collect_main(
            ["--date", "20261224", "--module", "Modulo_I"]
        )

        self.assertEqual(result, 0)
        load_environment.assert_called_once_with()
        load.assert_called_once_with(
            "s3://lakehouse/staging/input/",
            module_definition=get_module_definition("module_i"),
            file_date="20261224",
            output_path=None,
        )

    @patch("jobs.cli.prepare_declarations")
    def test_standalone_prepare_declarations_entrypoint_remains_supported(
        self, load
    ):
        load.return_value = "staging/temp/20261224/CRG/Modulo_I/declaraciones.parquet"

        self.assertEqual(prepare_declarations_main(["--date", "20261224"]), 0)

        load.assert_called_once_with(
            "s3://lakehouse/staging/input/",
            module_definition=get_module_definition("module_i"),
            file_date="20261224",
            output_path=None,
        )

    @patch("jobs.cli.prepare_declarations")
    def test_prepare_declarations_alias_remains_supported(self, load):
        load.return_value = "staging/temp/20261224/CRG/Modulo_I/declaraciones.parquet"

        result = main(
            ["prepare-declarations", "--date", "20261224", "--module", "Modulo_I"]
        )

        self.assertEqual(result, 0)
        load.assert_called_once_with(
            "s3://lakehouse/staging/input/",
            module_definition=get_module_definition("module_i"),
            file_date="20261224",
            output_path=None,
        )

    @patch("jobs.cli.prepare_declarations")
    def test_collect_module_selects_application(self, load):
        load.return_value = "staging/temp/20261224/GTR/Modulo_A1/declaraciones.parquet"

        result = main(
            [
                "collect",
                "--date",
                "20261224",
                "--module",
                "Modulo_A1",
            ]
        )

        self.assertEqual(result, 0)
        load.assert_called_once_with(
            "s3://lakehouse/staging/input/",
            module_definition=get_module_definition("module_a1"),
            file_date="20261224",
            output_path=None,
        )

    def test_prepare_declarations_requires_date(self):
        with self.assertRaises(SystemExit):
            main(["prepare-declarations"])

    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli.ingest")
    @patch("jobs.cli.write_invalid_declarations")
    def test_ingest_uses_module_i_defaults(
        self, write_invalid_declarations, ingest, catalog_type
    ):
        operations = []
        ingest.return_value = {"DI001": 1, "DI002": 3, "DI003": 2}
        write_invalid_declarations.return_value = (
            "s3a://lakehouse/staging/temp/20261224/CRG/Modulo_I/"
            "declaraciones_invalidas.parquet"
        )
        catalog_type.return_value.delete_table_rows.side_effect = (
            lambda *args: operations.append(("delete_rows", args))
        )
        ingest.side_effect = lambda source, *_args, **_kwargs: (
            operations.append(("ingest", source)) or {"DI001": 1, "DI002": 3, "DI003": 2}
        )

        result = main(["ingest", "--date", "20261224"])

        self.assertEqual(result, 0)
        write_invalid_declarations.assert_called_once_with(
            "s3a://lakehouse/staging/temp/20261224/CRG/Modulo_I/declaraciones.parquet"
        )
        ingest.assert_called_once_with(
            "s3a://lakehouse/staging/temp/20261224/CRG/Modulo_I/declaraciones.parquet",
            get_module_definition("module_i"),
            namespace="raw",
            mode="append",
            catalog=catalog_type.return_value,
            file_date="20261224",
        )
        self.assertEqual(
            [
                call.args
                for call in catalog_type.return_value.delete_table_rows.call_args_list
            ],
            [
                ("di001", "raw"),
                ("di002", "raw"),
                ("di003", "raw"),
            ],
        )
        self.assertEqual(
            operations,
            [
                ("delete_rows", ("di001", "raw")),
                ("delete_rows", ("di002", "raw")),
                ("delete_rows", ("di003", "raw")),
                (
                    "ingest",
                    (
                        "s3a://lakehouse/staging/temp/20261224/CRG/Modulo_I/"
                        "declaraciones.parquet"
                    ),
                ),
            ],
        )

    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli.ingest")
    @patch("jobs.cli.write_invalid_declarations")
    def test_ingest_module_selects_application(
        self, write_invalid_declarations, ingest, catalog_type
    ):
        ingest.return_value = {"21": 1}

        self.assertEqual(
            main(
                [
                    "ingest",
                    "--date",
                    "20261224",
                    "--module",
                    "Modulo_A1",
                ]
            ),
            0,
        )

        source = (
            "s3a://lakehouse/staging/temp/20261224/GTR/Modulo_A1/"
            "declaraciones.parquet"
        )
        write_invalid_declarations.assert_called_once_with(source)
        ingest.assert_called_once_with(
            source,
            get_module_definition("module_a1"),
            namespace="raw",
            mode="append",
            catalog=catalog_type.return_value,
            file_date="20261224",
        )
        catalog_type.return_value.delete_table_rows.assert_called_once_with("gtr21", "raw")

    @patch("jobs.cli._table_definitions_by_namespace")
    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli.ingest")
    def test_ingest_explicit_source_only_clears_selected_module_raw_tables(
        self, ingest, catalog_type, discover_definitions
    ):
        ingest.return_value = {}
        unrelated_crg = Mock()
        unrelated_crg.name = "di004"
        unrelated_gtr = Mock()
        unrelated_gtr.name = "gtr22"
        discover_definitions.return_value = (
            ("raw", get_table_definition("di001")),
            ("raw", get_table_definition("di002")),
            ("raw", get_table_definition("di003")),
            ("raw", get_table_definition("gtr21")),
            ("raw", unrelated_crg),
            ("raw", unrelated_gtr),
            ("curated", get_table_definition("di001")),
            ("curated", get_table_definition("gtr21")),
        )
        for module, expected_tables in (
            ("Modulo_I", ("di001", "di002", "di003")),
            ("Modulo_A1", ("gtr21",)),
        ):
            with self.subTest(module=module):
                catalog = catalog_type.return_value
                catalog.reset_mock()
                self.assertEqual(main(["ingest", "input/", "--module", module]), 0)
                self.assertEqual(
                    [call.args for call in catalog.delete_table_rows.call_args_list],
                    [(table, "raw") for table in expected_tables],
                )
                catalog.truncate_table.assert_not_called()
                catalog.drop_tables.assert_not_called()
        discover_definitions.assert_not_called()

    @patch("jobs.cli._module_definition_by_display_name")
    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli.ingest")
    def test_ingest_cleanup_uses_declared_raw_table_mapping(
        self, ingest, catalog_type, get_module
    ):
        # Deliberately use a target that cannot be inferred from GTR/type 21.
        module = replace(
            get_module_definition("module_a1"), raw_tables={"21": "custom_people"}
        )
        get_module.return_value = module
        ingest.return_value = {"21": 1}

        self.assertEqual(main(["ingest", "input/", "--module", "Modulo_A1"]), 0)

        catalog_type.return_value.delete_table_rows.assert_called_once_with(
            "custom_people", "raw"
        )
        ingest.assert_called_once_with(
            "input/",
            module,
            namespace="raw",
            mode="append",
            catalog=catalog_type.return_value,
            file_date=None,
        )

    def test_ingest_requires_date_when_source_is_omitted(self):
        with self.assertRaisesRegex(ValueError, "source or --date"):
            main(["ingest"])

    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli.ingest")
    @patch("jobs.cli.write_invalid_declarations")
    @patch.dict("os.environ", {"ICEBERG_CATALOG_BUCKET": "custom-bucket"})
    def test_ingest_resolves_default_dataset_from_configured_bucket(
        self, write_invalid_declarations, ingest, catalog_type
    ):
        ingest.return_value = {}

        self.assertEqual(main(["ingest", "--date", "20261224"]), 0)

        write_invalid_declarations.assert_called_once_with(
            "s3a://custom-bucket/staging/temp/20261224/CRG/Modulo_I/"
            "declaraciones.parquet"
        )
        self.assertEqual(
            ingest.call_args.args[0],
            "s3a://custom-bucket/staging/temp/20261224/CRG/Modulo_I/"
            "declaraciones.parquet",
        )

    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli.ingest")
    @patch("jobs.cli.write_invalid_declarations")
    def test_ingest_passes_nested_source_prefix_to_spark_adapter(
        self, write_invalid_declarations, ingest, catalog_type
    ):
        ingest.return_value = {"DI002": 3}

        source = "s3://lakehouse/staging/input/"
        result = main(
            [
                "ingest",
                source,
            ]
        )

        self.assertEqual(result, 0)
        write_invalid_declarations.assert_not_called()
        ingest.assert_called_once_with(
            source,
            get_module_definition("module_i"),
            namespace="raw",
            mode="append",
            catalog=catalog_type.return_value,
            file_date=None,
        )

    @patch("jobs.cli.SparkCatalog")
    @patch("jobs.cli.ingest")
    def test_ingest_passes_local_prefix_directly(self, ingest, catalog_type):
        ingest.return_value = {"DI001": 2}

        result = main(["ingest", "input/"])

        self.assertEqual(result, 0)
        ingest.assert_called_once_with(
            "input/",
            get_module_definition("module_i"),
            namespace="raw",
            mode="append",
            catalog=catalog_type.return_value,
            file_date=None,
        )

    def test_ingest_rejects_internal_write_options(self):
        for option in ("--namespace", "--mode"):
            with self.subTest(option=option), self.assertRaises(SystemExit):
                main(["ingest", "input/", option, "value"])

    def test_ingest_module_i_alias_is_not_available(self):
        with self.assertRaises(SystemExit):
            main(["ingest-module-i", "input/"])

    @patch("jobs.cli.generate_and_merge")
    def test_merge_generates_rows_with_default_fproceso(self, generate_and_merge):
        result = main(["merge", "operaciones_titular"])

        self.assertEqual(result, 0)
        generate_and_merge.assert_called_once_with(
            "operaciones_titular",
            namespace="modeled",
            fproceso=None,
        )

    @patch("jobs.cli.generate_and_merge")
    def test_merge_accepts_namespace_and_fproceso(self, generate_and_merge):
        result = main(
            [
                "merge",
                "operaciones_titular",
                "--namespace",
                "analytics",
                "--fproceso",
                "202604",
            ]
        )

        self.assertEqual(result, 0)
        generate_and_merge.assert_called_once_with(
            "operaciones_titular",
            namespace="analytics",
            fproceso=202604,
        )

    def test_generation_commands_do_not_accept_seed(self):
        for command in (
            ["generate-data", "operaciones_titular", "--row-count", "1"],
            [
                "generate-fixed-width",
                "--entity",
                "1234",
                "--module",
                "I",
                "--date",
                "20261224",
                "--records",
                "1",
            ],
            ["merge", "operaciones_titular"],
        ):
            with self.subTest(command=command), self.assertRaises(SystemExit):
                main([*command, "--seed", "7"])


if __name__ == "__main__":
    unittest.main()
