import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock, patch

from datamodel.modules.registry import get_module_definition
from jobs.validations.engine.validation import (
    _expression_column,
    _load_formula_rules,
    _load_relations,
    _run_rules,
    create_spark_session,
    load_formulas,
    run_formulas,
    run_validation,
    store_results,
    submit,
)
from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, IntegerType, StringType


class ValidationRunnerTests(unittest.TestCase):
    def test_module_scoped_results_use_the_selected_module_not_application_default(
        self,
    ):
        module = replace(
            get_module_definition("module_i"), display_name="Modulo_Custom"
        )
        results = Mock()
        with patch.dict("os.environ", {"ICEBERG_CATALOG_BUCKET": "test-bucket"}):
            store_results(self.spark, results, "20260320", module=module)
        results.write.mode.return_value.parquet.assert_called_once_with(
            "s3a://test-bucket/staging/temp/20260320/CRG/Modulo_Custom/"
            "validaciones_modulos.parquet"
        )

    def test_module_formula_filter_does_not_execute_other_modules(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "formulas.csv"
            path.write_text(
                "VALIDATION_ID;MODULE_ID;EXPRESSION\n"
                "R1;I;T(orders).amount >= 0\n"
                "R2;A1;T(unrelated).amount >= 0\n",
                encoding="utf-8",
            )
            with (
                patch.object(self.spark, "table", return_value=self.dataframe) as table,
                patch("jobs.validations.engine.validation.store_results"),
            ):
                run_formulas(self.spark, path, "20260320", module_id="I")
            table.assert_called_once_with("`iceberg_catalog`.`raw`.`orders`")
            with self.assertRaisesRegex(ValueError, "No validations configured"):
                _load_formula_rules(path, module_id="missing")
            path.write_text(
                "VALIDATION_ID;EXPRESSION\nR1;T(orders).amount >= 0\n", encoding="utf-8"
            )
            with self.assertRaisesRegex(ValueError, "requires MODULE_ID"):
                _load_formula_rules(path, module_id="I")

    @patch("jobs.validations.engine.validation._create_spark_connect_session")
    def test_uses_configured_spark_connect_server(self, create_session):
        create_spark_session()

        create_session.assert_called_once_with(app_name="module-level-validations")

    def test_overwrites_validation_results_dataset_in_staging(self):
        results = Mock()
        writer = results.write.mode.return_value

        store_results(self.spark, results, "20240101")

        results.write.mode.assert_called_once_with("overwrite")
        writer.parquet.assert_called_once_with(
            "s3a://lakehouse/staging/temp/20240101/CRG/Modulo_I/"
            "validaciones_modulos.parquet"
        )
        self.assertEqual(
            [name for name, _, _ in results.mock_calls],
            ["write.mode", "write.mode().parquet"],
        )

    def test_stores_gtr_validation_results_in_gtr_staging_directory(self):
        results = Mock()
        with patch.dict("os.environ", {"ICEBERG_CATALOG_BUCKET": "test-bucket"}):
            store_results(self.spark, results, "20240101", application="gtr")

        results.write.mode.return_value.parquet.assert_called_once_with(
            "s3a://test-bucket/staging/temp/20240101/GTR/Modulo_A1/"
            "validaciones_modulos.parquet"
        )

    @classmethod
    def setUpClass(cls):
        cls.local_spark = (
            SparkSession.builder.master("local[1]")
            .appName("validation-runner-tests")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.local_spark.stop()

    def setUp(self):
        self.spark = self.local_spark
        self.dataframe = self.spark.createDataFrame(
            [
                (202401, "holder-1", -1),
                (202401, "holder-1", 1),
                (202402, "holder-2", None),
                (202403, "holder-3", 20),
            ],
            ["fproceso", "codigo_titular", "amount"],
        )

    def test_returns_holder_and_fproceso_for_a_violating_rule(self):
        with patch.object(self.spark, "table", return_value=self.dataframe) as table:
            result = run_validation(self.spark, "RULE-1", "T(orders).amount > 0")

        rows = result.collect()
        table.assert_called_once_with("`iceberg_catalog`.`raw`.`orders`")
        self.assertEqual(
            [(field.name, field.dataType) for field in result.schema.fields],
            [
                ("fproceso", IntegerType()),
                ("entidad", StringType()),
                ("codigo_operacion", StringType()),
                ("codigo_titular", StringType()),
                (
                    "validaciones_incumplidas",
                    ArrayType(StringType(), containsNull=True),
                ),
            ],
        )
        self.assertEqual(
            {
                (
                    row.fproceso,
                    row.entidad,
                    row.codigo_operacion,
                    row.codigo_titular,
                ): row.validaciones_incumplidas
                for row in rows
            },
            {
                (202401, None, None, "holder-1"): ["RULE-1"],
                (202402, None, None, "holder-2"): ["RULE-1"],
            },
        )

    def test_maps_source_process_and_holder_columns_to_result_key(self):
        dataframe = self.spark.createDataFrame(
            [
                (202401, "holder-1", -1),
                (202402, "holder-2", 1),
            ],
            ["proceso", "codigo_titular_riesgo", "amount"],
        )
        with patch.object(self.spark, "table", return_value=dataframe):
            result = run_validation(self.spark, "RULE-1", "T(di002).amount > 0")

        self.assertEqual(
            [
                (
                    row.fproceso,
                    row.entidad,
                    row.codigo_operacion,
                    row.codigo_titular,
                    row.validaciones_incumplidas,
                )
                for row in result.collect()
            ],
            [(202401, None, None, "holder-1", ["RULE-1"])],
        )

    def test_attributes_di001_operation_failures_to_related_holders(self):
        di001 = self.spark.createDataFrame(
            [
                ("ENT1", 202401, "op-invalid", "ZZ"),
                ("ENT1", 202401, "op-valid", "V19"),
                ("ENT1", 202401, "op-unlinked", "ZZ"),
            ],
            [
                "codigo_entidad",
                "proceso",
                "codigo_operacion",
                "tipo_producto",
            ],
        )
        di002 = self.spark.createDataFrame(
            [
                ("ENT1", 202401, "op-invalid", "holder-1"),
                ("ENT1", 202401, "op-invalid", "holder-2"),
                ("ENT1", 202401, "op-valid", "holder-3"),
            ],
            [
                "codigo_entidad",
                "proceso",
                "codigo_operacion",
                "codigo_titular_riesgo",
            ],
        )
        di003 = self.spark.createDataFrame(
            [("ENT1", 202401, "op-invalid", "holder-2")],
            [
                "codigo_entidad",
                "proceso",
                "codigo_operacion",
                "codigo_titular_riesgo",
            ],
        )
        tables = {
            "`iceberg_catalog`.`raw`.`di001`": di001,
            "`iceberg_catalog`.`raw`.`di002`": di002,
            "`iceberg_catalog`.`raw`.`di003`": di003,
        }
        with patch.object(
            self.spark, "table", side_effect=lambda identifier: tables[identifier]
        ):
            result = run_validation(
                self.spark,
                "AR002",
                "T(di001).tipo_producto IN ('V19', 'V24')",
            )

        self.assertEqual(
            {
                (
                    row.fproceso,
                    row.entidad,
                    row.codigo_operacion,
                    row.codigo_titular,
                ): row.validaciones_incumplidas
                for row in result.collect()
            },
            {
                (202401, "ENT1", "op-invalid", "holder-1"): ["AR002"],
                (202401, "ENT1", "op-invalid", "holder-2"): ["AR002"],
            },
        )

    def test_attributes_di002_orphans_to_their_holders_using_all_operation_keys(self):
        di002 = self.spark.createDataFrame(
            [
                ("ENT1", 202401, "op-matched", "holder-matched"),
                ("ENT1", 202401, "op-orphan", "holder-orphan"),
                ("ENT1", 202402, "op-cross-period", "holder-period"),
                ("ENT2", 202401, "op-matched", "holder-entity"),
            ],
            [
                "codigo_entidad",
                "proceso",
                "codigo_operacion",
                "codigo_titular_riesgo",
            ],
        )
        di001 = self.spark.createDataFrame(
            [("ENT1", 202401, "op-matched")],
            ["codigo_entidad", "proceso", "codigo_operacion"],
        )
        tables = {
            "`iceberg_catalog`.`raw`.`di002`": di002,
            "`iceberg_catalog`.`raw`.`di001`": di001,
        }
        expression = (
            "WITH d AS T(di002), o AS T(di001) "
            "LEFT JOIN o ON d.codigo_entidad = o.codigo_entidad "
            "AND d.proceso = o.proceso "
            "AND d.codigo_operacion = o.codigo_operacion "
            "CHECK o.codigo_operacion IS NOT NULL"
        )
        with patch.object(
            self.spark, "table", side_effect=lambda identifier: tables[identifier]
        ):
            result = run_validation(self.spark, "ML003", expression)

        self.assertEqual(
            {
                (row.fproceso, row.codigo_titular): row.validaciones_incumplidas
                for row in result.collect()
            },
            {
                (202401, "holder-orphan"): ["ML003"],
                (202402, "holder-period"): ["ML003"],
                (202401, "holder-entity"): ["ML003"],
            },
        )

    def test_rlike_validates_identifier_domain_patterns(self):
        dataframe = self.spark.createDataFrame(
            [
                (202401, "ES12345678A"),
                (202402, "ESA12345678"),
                (202403, "US123456789"),
                (202404, "US12345678A"),
            ],
            ["proceso", "codigo_titular_riesgo"],
        )
        with patch.object(self.spark, "table", return_value=dataframe):
            result = run_validation(
                self.spark,
                "AR014",
                "T(di002).codigo_titular_riesgo RLIKE "
                "'^(ES[0-9]{8}[A-Z]|ES[A-Z][0-9]{8}|US[0-9]{9})$'",
            )

        self.assertEqual(
            [
                (row.fproceso, row.codigo_titular, row.validaciones_incumplidas)
                for row in result.collect()
            ],
            [(202404, "US12345678A", ["AR014"])],
        )

    def test_evaluates_multiple_rules_with_one_source_table_read(self):
        with patch.object(self.spark, "table", return_value=self.dataframe) as table:
            result = _run_rules(
                self.spark,
                [
                    ("RULE-1", "T(orders).amount > 0"),
                    ("RULE-2", "T(orders).amount > -10"),
                ],
            )

        rows = result.collect()
        table.assert_called_once_with("`iceberg_catalog`.`raw`.`orders`")
        self.assertEqual(
            {
                (row.fproceso, row.codigo_titular): row.validaciones_incumplidas
                for row in rows
            },
            {
                (202401, "holder-1"): ["RULE-1"],
                (202402, "holder-2"): ["RULE-1", "RULE-2"],
            },
        )

    def test_leaves_caller_session_running(self):
        with patch.object(self.spark, "table", return_value=self.dataframe):
            run_validation(self.spark, "RULE-3", "T(orders).amount > 0").collect()
        self.assertEqual(self.local_spark.range(1).count(), 1)

    def test_rejects_multiple_table_aliases_without_explicit_join(self):
        with self.assertRaisesRegex(ValueError, "Every table alias must be joined"):
            _expression_column(
                "WITH a AS T(orders), b AS T(customers) CHECK a.customer_id = b.id"
            )

    def test_reads_and_executes_semicolon_delimited_formulas(self):
        with tempfile.TemporaryDirectory() as directory:
            formulas_path = Path(directory) / "formulas.csv"
            formulas_path.write_text(
                "VALIDATION_ID;MODULE_ID;EXPRESSION\n"
                "R1;orders;T(orders).amount > 0\n"
                "R2;orders;T(orders).amount < 100\n",
                encoding="utf-8",
            )

            with (
                patch.object(self.spark, "table", return_value=self.dataframe) as table,
                patch(
                    "jobs.validations.engine.validation.store_results"
                ) as store_results,
            ):
                result = run_formulas(
                    self.spark, formulas_path, "20240101", application="gtr"
                )
                results = store_results.call_args.args[1]
                rows = results.collect()

        self.assertIsNone(result)
        table.assert_called_once_with("`iceberg_catalog`.`raw`.`orders`")
        store_results.assert_called_once()
        self.assertEqual(
            store_results.call_args.kwargs, {"application": "gtr", "module": None}
        )
        self.assertEqual(
            {
                (row.fproceso, row.codigo_titular): row.validaciones_incumplidas
                for row in rows
            },
            {
                (202401, "holder-1"): ["R1"],
                (202402, "holder-2"): ["R1", "R2"],
            },
        )

    def test_all_passing_batch_still_overwrites_previous_failures(self):
        with tempfile.TemporaryDirectory() as directory:
            formulas_path = Path(directory) / "formulas.csv"
            formulas_path.write_text(
                "VALIDATION_ID;EXPRESSION\nR1;T(orders).amount > 0\n",
                encoding="utf-8",
            )
            passing = self.spark.createDataFrame(
                [(202401, "holder-1", 5)],
                ["fproceso", "codigo_titular", "amount"],
            )
            with (
                patch.object(self.spark, "table", return_value=passing),
                patch("jobs.validations.engine.validation.store_results") as store,
            ):
                run_formulas(self.spark, formulas_path, "20240101")
                store.assert_called_once()
                self.assertEqual(store.call_args.args[1].count(), 0)

    def test_loads_declared_relationships_and_keeps_formula_pair_contract(self):
        formulas_path = (
            Path(__file__).parents[1]
            / "src"
            / "jobs"
            / "validations"
            / "formulas"
            / "module-level.csv"
        )
        formulas = _load_formula_rules(formulas_path)
        relations = _load_relations()

        self.assertEqual(
            [
                (rule.validation_id, rule.relation_id)
                for rule in formulas
                if rule.relation_id
            ],
            [
                ("ML003", "direct"),
                ("ML003", "indirect"),
                ("ML003", "operation_has_holder"),
            ],
        )
        self.assertEqual(
            set(relations),
            {"direct", "indirect", "operation_has_holder"},
        )
        self.assertEqual(
            [
                (validation_id, expression)
                for validation_id, expression in load_formulas(formulas_path)
            ],
            [(rule.validation_id, rule.expression) for rule in formulas],
        )

    def test_module_relations_attribute_orphans_and_missing_coverage_at_correct_grains(
        self,
    ):
        formulas_path = (
            Path(__file__).parents[1]
            / "src"
            / "jobs"
            / "validations"
            / "formulas"
            / "module-level.csv"
        )
        di001 = self.spark.createDataFrame(
            [
                ("ENT1", 202401, "op-direct"),
                ("ENT1", 202401, "op-indirect"),
                ("ENT1", 202401, "op-uncovered"),
            ],
            ["codigo_entidad", "proceso", "codigo_operacion"],
        )
        di002 = self.spark.createDataFrame(
            [
                ("ENT1", 202401, "op-direct", "holder-direct", 1, 1, 1, 1),
                (
                    "ENT1",
                    202401,
                    "op-direct-orphan",
                    "holder-direct-orphan",
                    1,
                    1,
                    1,
                    1,
                ),
            ],
            [
                "codigo_entidad",
                "proceso",
                "codigo_operacion",
                "codigo_titular_riesgo",
                "directo_dispuesto_total",
                "directo_vencido",
                "directo_interes_mora",
                "directo_disponible",
            ],
        )
        di003 = self.spark.createDataFrame(
            [
                ("ENT1", 202401, "op-indirect", "holder-indirect", 1, 1, 1, 1),
                (
                    "ENT1",
                    202401,
                    "op-indirect-orphan",
                    "holder-indirect-orphan",
                    1,
                    1,
                    1,
                    1,
                ),
            ],
            [
                "codigo_entidad",
                "proceso",
                "codigo_operacion",
                "codigo_titular_riesgo",
                "indirecto_dispuesto_total",
                "indirecto_vencido",
                "indirecto_interes_mora",
                "indirecto_disponible",
            ],
        )
        tables = {
            "`iceberg_catalog`.`raw`.`di001`": di001,
            "`iceberg_catalog`.`raw`.`di002`": di002,
            "`iceberg_catalog`.`raw`.`di003`": di003,
        }
        with (
            patch.object(
                self.spark, "table", side_effect=lambda identifier: tables[identifier]
            ),
            patch("jobs.validations.engine.validation.store_results") as store_results,
        ):
            run_formulas(self.spark, formulas_path, "20240101")
            result = store_results.call_args.args[1]

        self.assertEqual(
            {
                (
                    row.fproceso,
                    row.entidad,
                    row.codigo_operacion,
                    row.codigo_titular,
                ): row.validaciones_incumplidas
                for row in result.collect()
            },
            {
                (202401, "ENT1", "op-direct-orphan", "holder-direct-orphan"): ["ML003"],
                (202401, "ENT1", "op-indirect-orphan", "holder-indirect-orphan"): [
                    "ML003"
                ],
                (202401, "ENT1", "op-uncovered", None): ["ML003"],
            },
        )

    def test_rejects_csv_without_required_columns(self):
        with tempfile.TemporaryDirectory() as directory:
            formulas_path = Path(directory) / "formulas.csv"
            formulas_path.write_text("RULE;FORMULA\nR1;true\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "missing required column"):
                run_formulas(self.spark, formulas_path, "20240101")

    def test_rejects_empty_formula_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            formulas_path = Path(directory) / "formulas.csv"
            formulas_path.write_text("VALIDATION_ID;EXPRESSION\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "contains no validations"):
                run_formulas(self.spark, formulas_path, "20240101")

    def test_compiles_all_formulas_in_repository(self):
        from csv import DictReader

        formulas_path = (
            Path(__file__).parents[1]
            / "src"
            / "jobs"
            / "validations"
            / "formulas"
            / "module-level.csv"
        )
        with formulas_path.open(newline="", encoding="utf-8") as formulas_file:
            formulas = list(DictReader(formulas_file, delimiter=";"))

        self.assertTrue(formulas)
        for formula in formulas:
            with self.subTest(validation_id=formula["VALIDATION_ID"]):
                _expression_column(formula["EXPRESSION"])


class ValidationSubmitTests(unittest.TestCase):
    @patch("jobs.validations.engine.validation.main", return_value=3)
    def test_submit_delegates_to_main_without_overriding_server_resources(self, main):
        result = submit(["formulas.csv"])

        self.assertEqual(result, 3)
        main.assert_called_once_with(["formulas.csv"])


if __name__ == "__main__":
    unittest.main()
