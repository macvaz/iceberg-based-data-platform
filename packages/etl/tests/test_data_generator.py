import unittest

from tables.registry import get_table_definition


class SparkDataGeneratorTests(unittest.TestCase):
    def test_spark_generator_preserves_timezone_aware_timestamp_type(self):

        from etl.data_generator.generate import generate_dataframe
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
