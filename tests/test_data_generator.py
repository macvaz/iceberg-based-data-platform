import datetime
import re
import unittest
from dataclasses import replace
from enum import Enum
from unittest.mock import call, patch

import pyarrow as pa

from commons.data_generator import generate_table, iter_generate_batches
from commons.data_generator.service import generate_and_write
from commons.datamodel.definitions import (
    ColumnDefinition,
    DomainValue,
    TableDefinition,
    get_table_definition,
)
from commons.lance.catalog import LanceCatalog
from commons.lance.table_metadata import get_table_metadata


class GenerateTableTests(unittest.TestCase):
    def test_iceberg_service_writes_generated_batches_without_lance_indexes(self):
        definition = replace(
            get_table_definition("aggregated_risk"), format="iceberg"
        )
        with (
            patch(
                "commons.data_generator.service.get_table_definition",
                return_value=definition,
            ),
            patch("commons.data_generator.service.IcebergCatalog") as catalog_type,
        ):
            result = generate_and_write(
                "aggregated_risk",
                row_count=3,
                namespace="iceberg_namespace",
                mode="overwrite",
                seed=17,
                month=202603,
            )

        catalog_type.assert_called_once_with("iceberg_namespace")
        self.assertIs(result, catalog_type.return_value.write.return_value)
        write_call = catalog_type.return_value.write.call_args
        self.assertEqual(write_call.args[0], "aggregated_risk")
        self.assertEqual(write_call.kwargs["mode"], "overwrite")
        batches = list(write_call.args[1])
        row_count = sum(batch.num_rows for batch in batches)
        self.assertGreaterEqual(row_count, 3)
        self.assertLessEqual(row_count, 10)
        self.assertEqual(
            {
                value.as_py()
                for batch in batches
                for value in batch.column(batch.schema.get_field_index("month"))
            },
            {202603},
        )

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
                ColumnDefinition("payload", pa.string(), length=113),
                ColumnDefinition("value", pa.int64()),
            ),
        )

        batches = list(iter_generate_batches(definition, row_count=10_000, seed=1))

        expected_rows = (1024 * 1024) // 121
        self.assertEqual(batches[0].num_rows, expected_rows)
        self.assertTrue(
            all(batch.num_rows * definition.record_size_bytes <= 1024 * 1024 for batch in batches)
        )

    def test_domain_expression_generates_each_declared_alternative(self):
        definition = TableDefinition(
            name="example",
            columns=(
                ColumnDefinition(
                    "holder_id",
                    pa.string(),
                    domain_expr="ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN",
                ),
            ),
        )
        values = generate_table(definition, row_count=100, seed=11).column(
            "holder_id"
        ).to_pylist()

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

        self.assertGreaterEqual(table.num_rows, 10)
        self.assertLessEqual(table.num_rows, 17)
        self.assertTrue(table.schema.equals(definition.to_schema()))
        key_counts = {}
        for holder_id, month in zip(
            table.column("holder_id").to_pylist(),
            table.column("month").to_pylist(),
        ):
            key = (holder_id, month)
            key_counts[key] = key_counts.get(key, 0) + 1
        self.assertTrue(
            all(4 <= count <= 8 for count in key_counts.values())
        )
        holder_ids = table.column("holder_id").to_pylist()
        self.assertTrue(
            all(
                re.fullmatch(
                    r"ES\d{8}[A-Z]|ES[A-Z]\d{8}|US\d{9}",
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
        definition = replace(get_table_definition("aggregated_risk"), format="lance")
        with (
            patch(
                "commons.data_generator.service.get_table_definition",
                return_value=definition,
            ),
            patch("commons.data_generator.service.LanceCatalog") as catalog_type,
        ):
            result = generate_and_write(
                "aggregated_risk",
                row_count=3,
                month=202603,
                seed=5,
            )

        self.assertIs(
            result, catalog_type.return_value.write_partitioned_batch.return_value
        )
        write_call = catalog_type.return_value.write_partitioned_batch.call_args
        self.assertEqual(write_call.args[:2], ("aggregated_risk",))
        self.assertEqual(write_call.kwargs["partition_value"], 202603)
        self.assertEqual(write_call.kwargs["mode"], "append")
        result.create_scalar_index.assert_has_calls(
            [
                call("date_time", "BTREE", replace=True),
                call("holder_id", "BTREE", replace=True),
            ]
        )
        batches = list(write_call.kwargs["batches"])
        written_rows = sum(batch.num_rows for batch in batches)
        self.assertGreaterEqual(written_rows, 3)
        self.assertLessEqual(written_rows, 10)
        self.assertEqual(
            {
                value.as_py()
                for batch in batches
                for value in batch.column(batch.schema.get_field_index("month"))
            },
            {202603},
        )

    @patch("commons.data_generator.service.LanceCatalog")
    @patch("commons.data_generator.service.get_lance_storage_options", return_value={})
    @patch("commons.data_generator.service.lance.write_dataset")
    @patch("commons.data_generator.service.get_table_definition")
    def test_service_streams_batches_through_one_lance_write(
        self, get_definition, write_dataset, _storage_options, catalog_type
    ):
        definition = TableDefinition(
            name="example",
            columns=(ColumnDefinition("value", pa.int64(), nullable=False),),
            index_columns=("value",),
        )
        get_definition.return_value = definition
        catalog_type.return_value.get_location.return_value = "s3://bucket/example.lance"

        result = generate_and_write("example", row_count=65_537, seed=5)

        self.assertIs(result, write_dataset.return_value)
        write_dataset.assert_called_once()
        reader = write_dataset.call_args.args[0]
        batches = list(reader)
        self.assertEqual([batch.num_rows for batch in batches], [65_537])
        write_dataset.return_value.create_scalar_index.assert_called_once_with(
            "value", "BTREE", replace=True
        )

    @patch("commons.lance.catalog.get_lance_storage_options", return_value={})
    @patch("commons.lance.catalog.lance.write_dataset")
    def test_partitioned_catalog_streams_validated_batches_in_one_write(
        self, write_dataset, _storage_options
    ):
        definition = get_table_definition("aggregated_risk")
        schema = definition.to_schema()
        batches = iter_generate_batches(
            definition,
            field_values={"month": (202603,)},
            row_count=3,
            seed=5,
        )
        reader = pa.RecordBatchReader.from_batches(schema, batches)

        with patch.object(
            LanceCatalog,
            "get_partition_location",
            return_value="s3://bucket/aggregated_risk/month=202603.lance",
        ):
            result = LanceCatalog().write_partitioned_batch(
                "aggregated_risk", 202603, reader
            )

        self.assertIs(result, write_dataset.return_value)
        write_dataset.assert_called_once()
        written_batches = list(write_dataset.call_args.args[0])
        written_rows = sum(batch.num_rows for batch in written_batches)
        self.assertGreaterEqual(written_rows, 3)
        self.assertLessEqual(written_rows, 10)
        month_index = schema.get_field_index("month")
        self.assertEqual(
            {
                value.as_py()
                for batch in written_batches
                for value in batch.column(month_index)
            },
            {202603},
        )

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
