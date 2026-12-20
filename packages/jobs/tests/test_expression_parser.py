import csv
import unittest
from pathlib import Path

from datamodel.tables.aggregated_risk.table import AGGREGATED_RISK_TABLE
from jobs.validations.engine.parser import ColumnReference, parse_expression
from lark.exceptions import UnexpectedInput

FORMULAS_PATH = (
    Path(__file__).parents[1]
    / "src"
    / "jobs"
    / "validations"
    / "formulas"
    / "intra-module.csv"
)


class ExpressionParserTests(unittest.TestCase):
    def test_ar001_uses_aggregated_risk_fproceso_bounds(self):
        fproceso = next(
            column for column in AGGREGATED_RISK_TABLE.columns if column.name == "fproceso"
        )
        with FORMULAS_PATH.open(newline="", encoding="utf-8") as rules_file:
            rules = {
                rule["VALIDATION_ID"]: rule
                for rule in csv.DictReader(rules_file, delimiter=";")
            }

        self.assertIsNotNone(fproceso.min_value)
        self.assertIsNotNone(fproceso.max_value)
        self.assertEqual(
            rules["AR001"]["EXPRESSION"],
            f"T(aggregated_risk).fproceso BETWEEN {fproceso.min_value} AND {fproceso.max_value}",
        )

    def test_table_reference_defaults_to_curated_schema(self):
        parsed = parse_expression("T(aggregated_risk).fproceso >= 202601")

        references = list(parsed.scan_values(lambda value: isinstance(value, ColumnReference)))
        self.assertEqual(
            references,
            [ColumnReference("curated", "aggregated_risk", "fproceso")],
        )

    def test_table_reference_accepts_explicit_schema(self):
        parsed = parse_expression("T(staging.aggregated_risk).fproceso = 202601")

        references = list(parsed.scan_values(lambda value: isinstance(value, ColumnReference)))
        self.assertEqual(
            references,
            [ColumnReference("staging", "aggregated_risk", "fproceso")],
        )

    def test_table_alias_resolves_to_normalized_column_reference(self):
        parsed = parse_expression(
            "WITH ar AS T(aggregated_risk) CHECK ar.fproceso >= 202601"
        )

        references = list(parsed.scan_values(lambda value: isinstance(value, ColumnReference)))
        self.assertEqual(
            references,
            [ColumnReference("curated", "aggregated_risk", "fproceso")],
        )

    def test_multiple_table_aliases_support_explicit_schemas(self):
        parsed = parse_expression(
            "WITH ar AS T(aggregated_risk), "
            "customer AS T(staging.customer) "
            "CHECK ar.holder_id = customer.holder_id"
        )

        references = list(parsed.scan_values(lambda value: isinstance(value, ColumnReference)))
        self.assertEqual(
            references,
            [
                ColumnReference("curated", "aggregated_risk", "holder_id"),
                ColumnReference("staging", "customer", "holder_id"),
            ],
        )

    def test_table_alias_must_be_declared_exactly_once(self):
        with self.assertRaisesRegex(ValueError, "Unknown table alias"):
            parse_expression("WITH ar AS T(aggregated_risk) CHECK other.fproceso >= 202601")

        with self.assertRaisesRegex(ValueError, "Duplicate table alias"):
            parse_expression(
                "WITH ar AS T(aggregated_risk), ar AS T(staging.aggregated_risk) "
                "CHECK ar.fproceso >= 202601"
            )

    def test_rejects_malformed_expression(self):
        with self.assertRaises(UnexpectedInput):
            parse_expression("T(aggregated_risk).fproceso =")

    def test_intra_module_rules_reference_defined_aggregated_risk_columns(self):
        column_names = {column.name for column in AGGREGATED_RISK_TABLE.columns}

        with FORMULAS_PATH.open(newline="", encoding="utf-8") as rules_file:
            rules = list(csv.DictReader(rules_file, delimiter=";"))

        self.assertGreater(len(rules), 0)
        for rule in rules:
            with self.subTest(validation_id=rule["VALIDATION_ID"]):
                self.assertEqual(rule["MODULE_ID"], AGGREGATED_RISK_TABLE.name)
                parsed = parse_expression(rule["EXPRESSION"])
                references = parsed.scan_values(
                    lambda value: isinstance(value, ColumnReference)
                )
                for reference in references:
                    self.assertEqual(reference.table, AGGREGATED_RISK_TABLE.name)
                    self.assertIn(reference.attribute, column_names)


if __name__ == "__main__":
    unittest.main()
