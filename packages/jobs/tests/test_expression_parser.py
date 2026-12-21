import csv
import unittest
from pathlib import Path

from datamodel.tables.raw.di001 import DI001
from datamodel.tables.raw.di002 import DI002
from datamodel.tables.raw.di003 import DI003
from jobs.validations.engine.parser import ColumnReference, parse_expression
from lark.exceptions import UnexpectedInput

FORMULAS_PATH = (
    Path(__file__).parents[1]
    / "src"
    / "jobs"
    / "validations"
    / "formulas"
    / "module-level.csv"
)


class ExpressionParserTests(unittest.TestCase):
    def test_module_level_rules_include_di002_operation_referential_integrity(self):
        with FORMULAS_PATH.open(newline="", encoding="utf-8") as rules_file:
            rules = list(csv.DictReader(rules_file, delimiter=";"))

        rule = next(rule for rule in rules if rule["VALIDATION_ID"] == "ML003")
        self.assertEqual(rule["MODULE_ID"], "I")
        parsed = parse_expression(rule["EXPRESSION"])
        self.assertEqual(
            parsed.bindings,
            (("d", ("raw", "DI002")), ("o", ("raw", "DI001"))),
        )
        self.assertEqual(len(parsed.joins), 1)
        join_columns = {
            (reference.alias, reference.attribute)
            for reference in parsed.joins[0].condition.scan_values(
                lambda value: isinstance(value, ColumnReference)
            )
        }
        self.assertEqual(
            join_columns,
            {
                ("d", "codigo_entidad"),
                ("d", "proceso"),
                ("d", "codigo_operacion"),
                ("o", "codigo_entidad"),
                ("o", "proceso"),
                ("o", "codigo_operacion"),
            },
        )

    def test_table_reference_defaults_to_raw_schema(self):
        parsed = parse_expression("T(riesgo_agregado).fproceso >= 202601")

        references = list(parsed.scan_values(lambda value: isinstance(value, ColumnReference)))
        self.assertEqual(
            references,
            [ColumnReference("raw", "riesgo_agregado", "fproceso")],
        )

    def test_table_reference_accepts_explicit_schema(self):
        parsed = parse_expression("T(staging.riesgo_agregado).fproceso = 202601")

        references = list(parsed.scan_values(lambda value: isinstance(value, ColumnReference)))
        self.assertEqual(
            references,
            [ColumnReference("staging", "riesgo_agregado", "fproceso")],
        )

    def test_table_alias_resolves_to_normalized_column_reference(self):
        parsed = parse_expression(
            "WITH ar AS T(riesgo_agregado) CHECK ar.fproceso >= 202601"
        )

        references = list(parsed.scan_values(lambda value: isinstance(value, ColumnReference)))
        self.assertEqual(
            references,
            [ColumnReference("raw", "riesgo_agregado", "fproceso", "ar")],
        )

    def test_multiple_table_aliases_support_explicit_schemas(self):
        parsed = parse_expression(
            "WITH ar AS T(riesgo_agregado), "
            "customer AS T(staging.customer) "
            "LEFT JOIN customer ON ar.customer_id = customer.id "
            "CHECK ar.holder_id = customer.holder_id"
        )

        references = list(parsed.scan_values(lambda value: isinstance(value, ColumnReference)))
        self.assertEqual(
            references,
            [
                ColumnReference("raw", "riesgo_agregado", "holder_id", "ar"),
                ColumnReference("staging", "customer", "holder_id", "customer"),
                ColumnReference("raw", "riesgo_agregado", "customer_id", "ar"),
                ColumnReference("staging", "customer", "id", "customer"),
            ],
        )

    def test_table_alias_must_be_declared_exactly_once(self):
        with self.assertRaisesRegex(ValueError, "Unknown table alias"):
            parse_expression("WITH ar AS T(riesgo_agregado) CHECK other.fproceso >= 202601")

        with self.assertRaisesRegex(ValueError, "Duplicate table alias"):
            parse_expression(
                "WITH ar AS T(riesgo_agregado), ar AS T(staging.riesgo_agregado) "
                "CHECK ar.fproceso >= 202601"
            )

    def test_rejects_malformed_expression(self):
        with self.assertRaises(UnexpectedInput):
            parse_expression("T(riesgo_agregado).fproceso =")

    def test_module_level_rules_only_reference_defined_raw_columns(self):
        with FORMULAS_PATH.open(newline="", encoding="utf-8") as rules_file:
            rules = list(csv.DictReader(rules_file, delimiter=";"))

        self.assertGreater(len(rules), 0)
        self.assertEqual(
            {rule["VALIDATION_ID"] for rule in rules},
            {"ML001", "ML002", "ML003"},
        )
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
                for reference in references:
                    self.assertEqual(reference.schema, "raw")
                    table = tables[reference.table]
                    column_names = {column.name for column in table.columns}
                    self.assertIn(reference.attribute, column_names)


if __name__ == "__main__":
    unittest.main()
