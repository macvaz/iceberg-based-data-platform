import datetime
import re
import unittest
from enum import Enum

from commons.data_generator import (
    format_fixed_width_record,
    generate_table,
    iter_generate_batches,
)
from commons.datamodel.definitions import (
    ColumnDefinition,
    DomainValue,
    FileField,
    TableDefinition,
)
from commons.datamodel.types import date, int64, string


class DataGeneratorTests(unittest.TestCase):
    def test_formats_fixed_width_fields_by_pic_type_and_position(self):
        fields = (
            FileField("R", "2", "amount", "9(3)", 4, 3),
            FileField("R", "1", "name", "X(3)", 1, 3),
        )

        record = format_fixed_width_record(
            fields, "R", {"name": "AB", "amount": "7"}
        )

        self.assertEqual(record, "AB 007")
        self.assertEqual(len(record), 6)

    def test_fixed_width_formatter_rejects_invalid_values(self):
        fields = (FileField("R", "1", "amount", "9(2)", 1, 2),)

        with self.assertRaisesRegex(ValueError, "must be digits"):
            format_fixed_width_record(fields, "R", {"amount": "1A"})

        with self.assertRaisesRegex(ValueError, "missing values"):
            format_fixed_width_record(fields, "R", {})

    def test_fixed_width_formatter_uses_and_pads_fixed_values(self):
        fields = (
            FileField("R", "1", "kind", "X(4)", 1, 4, fixed_value="AB"),
            FileField("R", "2", "name", "X(3)", 5, 3),
        )

        record = format_fixed_width_record(fields, "R", {"name": "X"})

        self.assertEqual(record, "AB  X  ")

    def test_fixed_width_formatter_allows_explicit_value_to_override_fixed_value(self):
        fields = (
            FileField("R", "1", "kind", "X(2)", 1, 2, fixed_value="AB"),
        )

        record = format_fixed_width_record(fields, "R", {"kind": "Z"})

        self.assertEqual(record, "Z ")

    def test_iter_generate_batches_yields_bounded_batches_with_complete_rows(self):
        definition = TableDefinition(
            name="example",
            columns=(
                ColumnDefinition("status", string()),
                ColumnDefinition("value", int64()),
            ),
        )

        batches = list(
            iter_generate_batches(
                definition,
                {"status": ("ok",), "value": (7,)},
                row_count=7,
                seed=1,
                batch_size=3,
            )
        )

        self.assertEqual([len(batch["status"]) for batch in batches], [3, 3, 1])
        self.assertEqual(sum(len(batch["status"]) for batch in batches), 7)
        self.assertTrue(all(set(batch) == {"status", "value"} for batch in batches))

    def test_definition_batch_size_uses_estimated_record_size(self):
        definition = TableDefinition(
            name="sized_rows",
            columns=(
                ColumnDefinition("payload", string(), length=113),
                ColumnDefinition("value", int64()),
            ),
        )

        batches = list(iter_generate_batches(definition, row_count=10_000, seed=1))
        batch_sizes = [len(batch["payload"]) for batch in batches]
        expected_rows = (1024 * 1024) // 121

        self.assertEqual(batch_sizes[0], expected_rows)
        self.assertTrue(
            all(size * definition.record_size_bytes <= 1024 * 1024 for size in batch_sizes)
        )

    def test_domain_expression_generates_each_declared_alternative(self):
        definition = TableDefinition(
            name="example",
            columns=(
                ColumnDefinition(
                    "holder_id",
                    string(),
                    domain_expr="ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN",
                ),
            ),
        )

        values = generate_table(definition, row_count=100, seed=11)["holder_id"]

        first_pattern = r"ES\d{8}[A-Z]"
        second_pattern = r"ES[A-Z]\d{8}"
        third_pattern = r"US\d{9}"

        self.assertTrue(
            all(
                re.fullmatch(
                    rf"{first_pattern}|{second_pattern}|{third_pattern}", value
                )
                for value in values
            )
        )
        self.assertTrue(any(re.fullmatch(first_pattern, value) for value in values))
        self.assertTrue(any(re.fullmatch(second_pattern, value) for value in values))
        self.assertTrue(any(re.fullmatch(third_pattern, value) for value in values))

    def test_generates_rows_with_values_from_each_field_domain(self):
        definition = TableDefinition(
            name="example",
            columns=(
                ColumnDefinition("status", string()),
                ColumnDefinition("amount", int64(), nullable=True),
                ColumnDefinition("date", date()),
            ),
        )

        table = generate_table(
            definition,
            {
                "status": ("ok", "failed"),
                "amount": (1, 2, None),
                "date": (datetime.date(2026, 12, 1),),
            },
            row_count=20,
            seed=7,
        )

        self.assertEqual(len(table["status"]), 20)
        self.assertTrue(set(table["status"]) <= {"ok", "failed"})
        self.assertTrue(set(table["amount"]) <= {1, 2, None})
        self.assertEqual(set(table["date"]), {datetime.date(2026, 12, 1)})

    def test_accepts_code_enum_as_field_domain(self):
        class RiskType(Enum):
            LOW = "low"
            HIGH = "high"

        definition = TableDefinition(
            name="example",
            columns=(ColumnDefinition("risk_type", string()),),
        )

        table = generate_table(
            definition,
            {"risk_type": RiskType},
            row_count=10,
            seed=3,
        )

        self.assertTrue(set(table["risk_type"]) <= {value.value for value in RiskType})

    def test_generates_from_table_definition_domains(self):
        definition = TableDefinition(
            name="example",
            columns=(
                ColumnDefinition(
                    "status",
                    string(),
                    domain=(DomainValue("ok", "Okay"), DomainValue("failed", "Failed")),
                ),
                ColumnDefinition("amount", int64()),
            ),
        )

        table = generate_table(
            definition,
            row_count=20,
            field_values={"amount": (1, 2)},
            seed=7,
        )

        self.assertEqual(set(table), {"status", "amount"})
        self.assertEqual(len(table["status"]), 20)
        self.assertTrue(set(table["status"]) <= {"ok", "failed"})
        self.assertTrue(set(table["amount"]) <= {1, 2})

    def test_rejects_null_in_non_nullable_domain(self):
        definition = TableDefinition(
            name="example",
            columns=(ColumnDefinition("value", int64()),),
        )

        with self.assertRaisesRegex(ValueError, "Non-nullable field 'value'"):
            generate_table(definition, {"value": (1, None)}, row_count=1)

    def test_rejects_unknown_field_domain(self):
        definition = TableDefinition(
            name="example",
            columns=(ColumnDefinition("value", int64()),),
        )

        with self.assertRaisesRegex(ValueError, "Unknown field domains"):
            generate_table(definition, {"value": [1], "extra": [1]}, row_count=1)
