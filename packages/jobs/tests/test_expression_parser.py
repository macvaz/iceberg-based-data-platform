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
RELATIONS_PATH = FORMULAS_PATH.with_name("module-level-relations.csv")


class ExpressionParserTests(unittest.TestCase):
    def test_module_level_integrity_rules_reference_named_relations(self):
        with FORMULAS_PATH.open(newline="", encoding="utf-8") as rules_file:
            rules = list(csv.DictReader(rules_file, delimiter=";"))

        integrity_rules = [
            rule for rule in rules if rule["VALIDATION_ID"] == "ML003"
        ]
        self.assertEqual(
            {rule["RELATION_ID"] for rule in integrity_rules},
            {"direct", "indirect", "operation_has_holder"},
        )
        self.assertTrue(all(rule["MODULE_ID"] == "I" for rule in integrity_rules))

        with RELATIONS_PATH.open(newline="", encoding="utf-8") as relations_file:
            relations = {
                row["RELATION_ID"]: row
                for row in csv.DictReader(relations_file, delimiter=";")
            }

        self.assertEqual(set(relations), {"direct", "indirect", "operation_has_holder"})
        for relation_id, relation in relations.items():
            with self.subTest(relation_id=relation_id):
                parsed = parse_expression(relation["RELATION_EXPRESSION"])
                self.assertEqual(len(parsed.joins), 2 if relation_id == "operation_has_holder" else 1)
                join_columns = {
                    (reference.alias, reference.attribute)
                    for join in parsed.joins
                    for reference in join.condition.scan_values(
                        lambda value: isinstance(value, ColumnReference)
                    )
                }
                self.assertEqual(
                    {attribute for _, attribute in join_columns},
                    {"codigo_entidad", "proceso", "codigo_operacion"},
                )
                self.assertEqual(
                    relation["ATTRIBUTION"],
                    "operation" if relation_id == "operation_has_holder" else "holder",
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
