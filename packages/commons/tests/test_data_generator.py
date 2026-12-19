import datetime
import re
import unittest
from enum import Enum

import pyarrow as pa
from commons.data_generator import generate_table, iter_generate_batches
from commons.datamodel.definitions import ColumnDefinition, DomainValue, TableDefinition
from commons.datamodel.types import int64, string


class DataGeneratorTests(unittest.TestCase):
    def test_iter_generate_batches_yields_bounded_batches_with_complete_rows(self):

        schema = pa.schema(
            [
                pa.field("status", pa.string(), nullable=False),
                pa.field("value", pa.int64(), nullable=False),
            ]
        )

        batches = list(
            iter_generate_batches(
                schema,
                {"status": ("ok",), "value": (7,)},
                row_count=7,
                seed=1,
                batch_size=3,
            )
        )

        self.assertEqual([batch.num_rows for batch in batches], [3, 3, 1])

        self.assertEqual(sum(batch.num_rows for batch in batches), 7)

        self.assertTrue(all(batch.schema.equals(schema) for batch in batches))

    def test_definition_batch_size_uses_estimated_record_size(self):

        definition = TableDefinition(
            name="sized_rows",
            columns=(
                ColumnDefinition("payload", string(), length=113),
                ColumnDefinition("value", int64()),
            ),
        )

        batches = list(iter_generate_batches(definition, row_count=10_000, seed=1))

        expected_rows = (1024 * 1024) // 121

        self.assertEqual(batches[0].num_rows, expected_rows)

        self.assertTrue(
            all(
                batch.num_rows * definition.record_size_bytes <= 1024 * 1024
                for batch in batches
            )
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

        values = (
            generate_table(definition, row_count=100, seed=11)
            .column("holder_id")
            .to_pylist()
        )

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

        schema = pa.schema(
            [
                pa.field("status", pa.string(), nullable=False),
                pa.field("amount", pa.int64(), nullable=True),
                pa.field("date", pa.date32(), nullable=False),
            ]
        )

        table = generate_table(
            schema,
            {
                "status": ("ok", "failed"),
                "amount": (1, 2, None),
                "date": (datetime.date(2026, 12, 1),),
            },
            row_count=20,
            seed=7,
        )

        self.assertEqual(table.num_rows, 20)

        self.assertTrue(table.schema.equals(schema))

        self.assertTrue(set(table.column("status").to_pylist()) <= {"ok", "failed"})

        self.assertTrue(set(table.column("amount").to_pylist()) <= {1, 2, None})

    def test_accepts_code_enum_as_field_domain(self):

        class RiskType(Enum):
            LOW = "low"

            HIGH = "high"

        schema = pa.schema([pa.field("risk_type", pa.string(), nullable=False)])

        table = generate_table(
            schema,
            {"risk_type": RiskType},
            row_count=10,
            seed=3,
        )

        self.assertTrue(
            set(table.column("risk_type").to_pylist())
            <= {value.value for value in RiskType}
        )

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

        self.assertTrue(table.schema.equals(definition.to_schema()))

        self.assertTrue(set(table.column("status").to_pylist()) <= {"ok", "failed"})

        self.assertTrue(set(table.column("amount").to_pylist()) <= {1, 2})

    def test_rejects_null_in_non_nullable_domain(self):

        schema = pa.schema([pa.field("value", pa.int64(), nullable=False)])

        with self.assertRaisesRegex(ValueError, "Non-nullable field 'value'"):
            generate_table(schema, {"value": (1, None)}, row_count=1)

    def test_rejects_missing_field_domain(self):

        schema = pa.schema([pa.field("value", pa.int64())])

        with self.assertRaisesRegex(ValueError, "Missing field domains"):
            generate_table(schema, {}, row_count=1)

    def test_rejects_unknown_field_domain(self):

        schema = pa.schema([pa.field("value", pa.int64())])

        with self.assertRaisesRegex(ValueError, "Unknown field domains"):
            generate_table(schema, {"value": [1], "extra": [1]}, row_count=1)
