import csv
import unittest
from pathlib import Path

from datamodel.files.crg.module_i import MODULE_I_FIELDS
from datamodel.tables.di001 import DI001
from datamodel.tables.di002 import DI002
from datamodel.tables.di003 import DI003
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
    def test_ar001_uses_staging_process_bounds(self):
        with FORMULAS_PATH.open(newline="", encoding="utf-8") as rules_file:
            rules = [
                rule
                for rule in csv.DictReader(rules_file, delimiter=";")
                if rule["VALIDATION_ID"] == "AR001"
            ]

        self.assertEqual(
            rules,
            [
                {
                    "VALIDATION_ID": "AR001",
                    "MODULE_ID": "I",
                    "EXPRESSION": "T(staging.DI002).proceso BETWEEN 201001 AND 209912",
                },
                {
                    "VALIDATION_ID": "AR001",
                    "MODULE_ID": "I",
                    "EXPRESSION": "T(staging.DI003).proceso BETWEEN 201001 AND 209912",
                },
            ],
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

    def test_intra_module_rules_only_reference_defined_staging_columns(self):
        with FORMULAS_PATH.open(newline="", encoding="utf-8") as rules_file:
            rules = list(csv.DictReader(rules_file, delimiter=";"))

        self.assertGreater(len(rules), 0)
        self.assertEqual(
            {rule["VALIDATION_ID"] for rule in rules},
            {
                "AR001",
                "AR002",
                "AR003",
                "AR006",
                "AR007",
                "AR008",
                "AR009",
                "AR010",
                "AR011",
                "AR012",
                "AR013",
                "AR014",
            },
        )
        referenced_fields = set()
        tables = {"DI001": DI001, "DI002": DI002, "DI003": DI003}
        for rule in rules:
            with self.subTest(validation_id=rule["VALIDATION_ID"]):
                self.assertEqual(rule["MODULE_ID"], "I")
                parsed = parse_expression(rule["EXPRESSION"])
                references = list(
                    parsed.scan_values(
                        lambda value: isinstance(value, ColumnReference)
                    )
                )
                self.assertEqual(
                    len({(reference.schema, reference.table) for reference in references}),
                    1,
                )
                table = tables[references[0].table]
                column_names = {column.name for column in table.columns}
                for reference in references:
                    self.assertEqual(reference.schema, "staging")
                    self.assertEqual(reference.table, table.name)
                    self.assertIn(reference.attribute, column_names)
                    referenced_fields.add((reference.table, reference.attribute))

        domain_fields = {
            (field.record_type, field.field_name)
            for field in MODULE_I_FIELDS
            if field.record_type in {"DI002", "DI003"}
            and field.field_name != "codigo_operacion"
            and (field.domain or field.domain_expr)
        }
        self.assertEqual(domain_fields - referenced_fields, set())


if __name__ == "__main__":
    unittest.main()
