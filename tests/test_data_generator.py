import datetime
import re
import unittest
from dataclasses import replace
from enum import Enum
from unittest.mock import patch

import pyarrow as pa

from commons.data_generator import generate_table, iter_generate_batches
from commons.data_generator.service import generate_and_write
from commons.datamodel.definitions import (
    ColumnDefinition,
    DomainValue,
    TableDefinition,
    get_table_definition,
)


class GenerateTableTests(unittest.TestCase):
    def test_spark_connect_service_writes_generated_dataframe(self):
        definition = replace(get_table_definition("aggregated_risk"), format="iceberg")
        dataframe = object()
        with (
            patch(
                "commons.data_generator.service.get_table_definition",
                return_value=definition,
            ),
            patch(
                "commons.data_generator.service.generate_dataframe",
                return_value=dataframe,
            ) as generate,
            patch("pyspark.sql.SparkSession") as spark_session,
            patch("api.services.spark_connect.SparkConnectCatalog") as catalog_type,
        ):
            catalog_type.return_value.connect_url = "sc://spark:15002"
            result = generate_and_write(
                "aggregated_risk",
                row_count=3,
                namespace="iceberg_namespace",
                mode="overwrite",
                seed=17,
                month=202603,
            )

        catalog_type.assert_called_once_with()
        self.assertIs(result, catalog_type.return_value.write.return_value)
        spark_session.builder.remote.assert_called_once_with("sc://spark:15002")
        generate.assert_called_once_with(
            spark_session.builder.remote.return_value.getOrCreate.return_value,
            definition,
            row_count=3,
            field_values={"month": (202603,)},
            seed=17,
        )
        catalog_type.return_value.write.assert_called_once_with(
            "aggregated_risk", "iceberg_namespace", dataframe, mode="overwrite"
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
                    pa.string(),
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
        self.assertTrue(all(4 <= count <= 8 for count in key_counts.values()))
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

    def test_spark_generator_preserves_timezone_aware_timestamp_type(self):
        from pyspark.sql import SparkSession
        from pyspark.sql.types import TimestampNTZType, TimestampType

        from etl.data_generator.generate import generate_dataframe

        spark = (
            SparkSession.builder.master("local[1]")
            .appName("timestamp-schema-test")
            .getOrCreate()
        )
        try:
            spark.conf.set("spark.sql.timestampType", "TIMESTAMP_NTZ")
            dataframe = generate_dataframe(
                spark,
                get_table_definition("aggregated_risk"),
                row_count=10,
                field_values={"month": (202603,)},
                seed=11,
            )

            timestamp_type = dataframe.schema["date_time"].dataType
            # Spark's TimestampType is TIMESTAMP_LTZ; its schema string is
            # simply "timestamp". Iceberg maps it to required timestamptz.
            self.assertIs(type(timestamp_type), TimestampType)
            self.assertNotIsInstance(timestamp_type, TimestampNTZType)
            self.assertEqual(
                str(
                    dataframe.select("date_time")
                    .toArrow()
                    .schema.field("date_time")
                    .type
                ),
                "timestamp[us, tz=UTC]",
            )
        finally:
            spark.stop()

    def test_aggregated_risk_declares_month_partition(self):
        definition = get_table_definition("aggregated_risk")

        self.assertEqual(definition.partition_columns, ("month",))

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

    @patch("api.services.spark_connect.SparkConnectCatalog")
    @patch("pyspark.sql.SparkSession")
    @patch("commons.data_generator.service.generate_dataframe")
    @patch("commons.data_generator.service.get_table_definition")
    def test_service_writes_one_generated_dataframe(
        self, get_definition, generate, spark_session, catalog_type
    ):
        definition = TableDefinition(
            name="example",
            columns=(ColumnDefinition("value", pa.int64(), nullable=False),),
        )
        dataframe = object()
        get_definition.return_value = definition
        generate.return_value = dataframe
        catalog_type.return_value.connect_url = "sc://spark:15002"

        result = generate_and_write("example", row_count=65_537, seed=5)

        write = catalog_type.return_value.write
        self.assertIs(result, write.return_value)
        write.assert_called_once_with("example", "curated", dataframe, mode="append")
        generate.assert_called_once_with(
            spark_session.builder.remote.return_value.getOrCreate.return_value,
            definition,
            row_count=65_537,
            field_values={},
            seed=5,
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
