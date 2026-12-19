import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from jobs.validations.engine.validation import (
    ValidationResult,
    _expression_column,
    run_formulas,
    run_validation,
)
from pyspark.sql import SparkSession


class ValidationRunnerTests(unittest.TestCase):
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
        self.spark = Mock()
        self.dataframe = self.spark.table.return_value
        self.dataframe.agg.return_value.first.return_value = {
            "total_rows": 12,
            "failed_rows": 3,
        }

    def test_runs_expression_against_its_catalog_table(self):
        result = run_validation(
            self.spark, "RULE-1", "T(orders).amount > 0"
        )

        self.assertEqual(result, ValidationResult("RULE-1", 12, 3))
        self.spark.table.assert_called_once_with("`lake`.`curated`.`orders`")
        self.dataframe.agg.assert_called_once()

    def test_runs_qualified_and_aliased_single_table_expression(self):
        result = run_validation(
            self.spark,
            "RULE-2",
            "WITH ar AS T(staging.aggregated_risk) "
            "CHECK ar.month BETWEEN 202001 AND 202612",
        )

        self.assertEqual(result.validation_id, "RULE-2")
        self.spark.table.assert_called_once_with(
            "`lake`.`staging`.`aggregated_risk`"
        )

    def test_executes_predicate_and_leaves_caller_session_running(self):
        dataframe = self.local_spark.createDataFrame(
            [(-1,), (1,), (None,)], ["amount"]
        )

        with patch.object(self.local_spark, "table", return_value=dataframe):
            result = run_validation(
                self.local_spark, "RULE-3", "T(orders).amount > 0"
            )

        self.assertEqual(result, ValidationResult("RULE-3", 3, 2))
        self.assertEqual(self.local_spark.range(1).count(), 1)

    def test_rejects_expressions_with_more_than_one_table(self):
        with self.assertRaisesRegex(ValueError, "Multi-table validations"):
            _expression_column(
                "WITH a AS T(orders), b AS T(customers) "
                "CHECK a.customer_id = b.id"
            )

        self.spark.table.assert_not_called()

    def test_reads_and_executes_semicolon_delimited_formulas(self):
        with tempfile.TemporaryDirectory() as directory:
            formulas_path = Path(directory) / "formulas.csv"
            formulas_path.write_text(
                "VALIDATION_ID;MODULE_ID;EXPRESSION\n"
                "R1;orders;T(orders).amount > 0\n"
                "R2;orders;T(orders).amount < 100\n",
                encoding="utf-8",
            )

            results = run_formulas(self.spark, formulas_path)

        self.assertEqual(
            results,
            [
                ValidationResult("R1", 12, 3),
                ValidationResult("R2", 12, 3),
            ],
        )
        self.assertEqual(self.spark.table.call_count, 2)

    def test_rejects_csv_without_required_columns(self):
        with tempfile.TemporaryDirectory() as directory:
            formulas_path = Path(directory) / "formulas.csv"
            formulas_path.write_text("RULE;FORMULA\nR1;true\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "missing required column"):
                run_formulas(self.spark, formulas_path)

    def test_rejects_empty_formula_csv(self):
        with tempfile.TemporaryDirectory() as directory:
            formulas_path = Path(directory) / "formulas.csv"
            formulas_path.write_text(
                "VALIDATION_ID;EXPRESSION\n", encoding="utf-8"
            )

            with self.assertRaisesRegex(ValueError, "contains no validations"):
                run_formulas(self.spark, formulas_path)

    def test_compiles_all_formulas_in_repository(self):
        from csv import DictReader

        formulas_path = (
            Path(__file__).parents[1]
            / "src"
            / "jobs"
            / "validations"
            / "formulas"
            / "intra-module.csv"
        )
        with formulas_path.open(newline="", encoding="utf-8") as formulas_file:
            formulas = list(DictReader(formulas_file, delimiter=";"))

        self.assertTrue(formulas)
        for formula in formulas:
            with self.subTest(validation_id=formula["VALIDATION_ID"]):
                _expression_column(formula["EXPRESSION"])


if __name__ == "__main__":
    unittest.main()
