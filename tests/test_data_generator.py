import datetime
import re
import unittest
from enum import Enum
from unittest.mock import patch

import pyarrow as pa

from commons.data_generator import generate_table
from commons.data_generator.service import generate_and_write
from commons.datamodel.definitions import (
    ColumnDefinition,
    DomainValue,
    TableDefinition,
    get_table_definition,
)
from commons.lance.table_metadata import get_table_metadata


class GenerateTableTests(unittest.TestCase):
    def test_domain_expression_generates_each_declared_alternative(self):
        definition = TableDefinition(
            name="example",
            columns=(
                ColumnDefinition(
                    "holder_id",
                    pa.string(),
                    domain_expr="ESNNNNNNNL || ESLNNNNNNN || USNNNNNNNN",
                ),
            ),
        )
        values = generate_table(definition, row_count=100, seed=11).column(
            "holder_id"
        ).to_pylist()

        first_pattern = r"ES\d{7}[A-Z]"
        second_pattern = r"ES[A-Z]\d{7}"
        third_pattern = r"US\d{8}"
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
                    pa.string(),
                    domain=(DomainValue("ok", "Okay"), DomainValue("failed", "Failed")),
                ),
                ColumnDefinition("amount", pa.int64()),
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

    def test_registered_definition_can_generate_default_synthetic_values(self):
        definition = get_table_definition("aggregated_risk")
        table = generate_table(definition, row_count=10, seed=11)

        self.assertEqual(table.num_rows, 10)
        self.assertTrue(table.schema.equals(definition.to_schema()))
        holder_ids = table.column("holder_id").to_pylist()
        self.assertTrue(
            all(
                re.fullmatch(
                    r"ES\d{7}[A-Z]|ES[A-Z]\d{7}|US\d{8}",
                    value,
                )
                for value in holder_ids
            )
        )
        self.assertTrue(
            all(
                isinstance(value, datetime.datetime)
                for value in table.column("date_time").to_pylist()
            )
        )
        self.assertTrue(
            any(value.hour != 0 for value in table.column("date_time").to_pylist())
        )

    def test_aggregated_risk_declares_month_partition(self):
        definition = get_table_definition("aggregated_risk")
        metadata = get_table_metadata("aggregated_risk")

        self.assertEqual(definition.partition_columns, ("month",))
        self.assertEqual(definition.index_columns, ("date_time", "holder_id"))
        self.assertEqual(
            tuple(partition.name for partition in metadata.partition_columns),
            ("month",),
        )
        self.assertIn("lance.partition-table", metadata.namespace_properties)

    def test_partitioned_defaults_keep_month_and_date_time_consistent(self):
        definition = get_table_definition("aggregated_risk")
        table = generate_table(
            definition,
            field_values={"month": (202603,)},
            row_count=20,
            seed=11,
        )

        self.assertEqual(set(table.column("month").to_pylist()), {202603})
        self.assertTrue(
            all(
                value.year == 2026 and value.month == 3
                for value in table.column("date_time").to_pylist()
            )
        )

    def test_partitioned_service_writes_to_the_selected_partition(self):
        with patch("commons.data_generator.service.LanceCatalog") as catalog_type:
            result = generate_and_write(
                "aggregated_risk",
                row_count=3,
                month=202603,
                seed=5,
            )

        self.assertIs(
            result, catalog_type.return_value.write_partitioned_batch.return_value
        )
        call = catalog_type.return_value.write_partitioned_batch.call_args
        self.assertEqual(call.args[:2], ("aggregated_risk",))
        self.assertEqual(call.kwargs["partition_value"], 202603)
        self.assertEqual(call.kwargs["mode"], "append")
        self.assertEqual({row["month"] for row in call.kwargs["rows"]}, {202603})

    def test_partitioned_service_requires_month(self):
        with self.assertRaisesRegex(ValueError, "month value is required"):
            generate_and_write("aggregated_risk", row_count=1)

    def test_rejects_missing_field_domain(self):
        schema = pa.schema([pa.field("value", pa.int64())])

        with self.assertRaisesRegex(ValueError, "Missing field domains"):
            generate_table(schema, {}, row_count=1)

    def test_rejects_unknown_field_domain(self):
        schema = pa.schema([pa.field("value", pa.int64())])

        with self.assertRaisesRegex(ValueError, "Unknown field domains"):
            generate_table(schema, {"value": [1], "extra": [1]}, row_count=1)


if __name__ == "__main__":
    unittest.main()
