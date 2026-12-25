import unittest

from datamodel.defaults import (
    DEFAULT_FPROCESO,
    DEFAULT_HOLDER_ID,
    IDENTIFICADOR_TITULAR,
)
from datamodel.tables.registry import get_table_definition


class SparkDataGeneratorTests(unittest.TestCase):
    def test_expression_domain_seed_offset_does_not_overflow_long(self):
        from jobs.data_generator.helpers import expression_domain_value
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F

        spark = (
            SparkSession.builder.master("local[1]")
            .appName("expression-domain-overflow-test")
            .getOrCreate()
        )

        try:
            value = expression_domain_value(
                "N",
                F.lit(1),
                (1 << 63) - 1,
            )

            generated = spark.range(1).select(value.alias("value")).first().value
            self.assertEqual(generated, "8")
        finally:
            spark.stop()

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
                get_table_definition("operaciones_titular"),
                row_count=10_000_000,
                field_values={
                    "fproceso": (DEFAULT_FPROCESO,),
                    IDENTIFICADOR_TITULAR: (DEFAULT_HOLDER_ID,),
                    "codigo_operacion": ("OP" + "0" * 58,),
                    "entidad": ("0049",),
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
                get_table_definition("operaciones_titular"),
                row_count=10,
                field_values={
                    "fproceso": (DEFAULT_FPROCESO,),
                    IDENTIFICADOR_TITULAR: (DEFAULT_HOLDER_ID,),
                },
                seed=11,
            )

            timestamp_type = dataframe.schema["fecha_hora"].dataType

            # Spark's TimestampType is TIMESTAMP_LTZ; its schema string is

            # simply "timestamp". Iceberg maps it to required timestamptz.

            self.assertIs(type(timestamp_type), TimestampType)

            self.assertIn(
                DEFAULT_HOLDER_ID,
                {
                    row[IDENTIFICADOR_TITULAR]
                    for row in dataframe.select(IDENTIFICADOR_TITULAR).collect()
                },
            )
            self.assertEqual(
                {row["fproceso"] for row in dataframe.select("fproceso").collect()},
                {DEFAULT_FPROCESO},
            )

            self.assertNotIsInstance(timestamp_type, TimestampNTZType)

        finally:
            spark.stop()
