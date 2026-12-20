import unittest

from datamodel.registry import get_table_definition
from datamodel.tables.aggregated_risk.constants import (
    DEFAULT_HOLDER_ID,
    DEFAULT_MONTH,
    HOLDER_ID,
)


class SparkDataGeneratorTests(unittest.TestCase):
    def test_large_generation_keeps_business_key_plan_compact(self):
        from jobs.data_generator.generate import generate_dataframe
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[1]")
            .appName("large-generator-plan-test")
            .getOrCreate()
        )

        try:
            dataframe = generate_dataframe(
                spark,
                get_table_definition("aggregated_risk"),
                row_count=10_000_000,
                field_values={
                    "month": (DEFAULT_MONTH,),
                    HOLDER_ID: (DEFAULT_HOLDER_ID,),
                },
                seed=7,
            )

            # The former implementation embedded millions of candidate holder
            # IDs in an array literal, making the logical plan scale with rows.
            logical_plan = dataframe._jdf.queryExecution().logical().toString()
            self.assertLess(len(logical_plan), 100_000)
        finally:
            spark.stop()

    def test_spark_generator_preserves_timezone_aware_timestamp_type(self):

        from jobs.data_generator.generate import generate_dataframe
        from pyspark.sql import SparkSession
        from pyspark.sql.types import TimestampNTZType, TimestampType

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
                field_values={
                    "month": (DEFAULT_MONTH,),
                    HOLDER_ID: (DEFAULT_HOLDER_ID,),
                },
                seed=11,
            )

            timestamp_type = dataframe.schema["date_time"].dataType

            # Spark's TimestampType is TIMESTAMP_LTZ; its schema string is

            # simply "timestamp". Iceberg maps it to required timestamptz.

            self.assertIs(type(timestamp_type), TimestampType)

            self.assertIn(
                DEFAULT_HOLDER_ID,
                {row[HOLDER_ID] for row in dataframe.select(HOLDER_ID).collect()},
            )
            self.assertEqual(
                {row["month"] for row in dataframe.select("month").collect()},
                {DEFAULT_MONTH},
            )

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
