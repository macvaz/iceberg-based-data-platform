import unittest
from unittest.mock import Mock, patch

import pyarrow as pa

from api.services.spark_connect import SparkConnectCatalog, _spark_type
from commons.datamodel.definitions import ColumnDefinition, TableDefinition


class SparkConnectTests(unittest.TestCase):
    @patch("api.services.spark_connect.SparkSession")
    def test_create_table_builds_iceberg_ddl_from_definition(self, spark_session):
        spark = spark_session.builder.remote.return_value.getOrCreate.return_value
        spark.sql.return_value.collect.return_value = [
            Mock(
                **{
                    "asDict.return_value": {
                        "col_name": "Location",
                        "data_type": "s3://bucket/table",
                    }
                }
            )
        ]
        definition = TableDefinition(
            name="events",
            columns=(
                ColumnDefinition("month", pa.int32()),
                ColumnDefinition("event_time", pa.timestamp("us", tz="UTC")),
                ColumnDefinition("event_name", pa.string(), nullable=True),
            ),
            partition_columns=("month",),
        )

        location = SparkConnectCatalog("sc://spark:15002").create_table(
            definition, "curated"
        )

        spark_session.builder.remote.assert_called_once_with("sc://spark:15002")
        statements = [call.args[0] for call in spark.sql.call_args_list]
        self.assertEqual(
            statements[0], "CREATE NAMESPACE IF NOT EXISTS `lake`.`curated`"
        )
        self.assertEqual(
            statements[1],
            "CREATE TABLE IF NOT EXISTS `lake`.`curated`.`events` "
            "(`month` INT NOT NULL, `event_time` TIMESTAMP_LTZ NOT NULL, "
            "`event_name` STRING) USING iceberg "
            "PARTITIONED BY (`month`)",
        )
        self.assertEqual(
            statements[2],
            "DESCRIBE TABLE EXTENDED `lake`.`curated`.`events`",
        )
        self.assertEqual(location, "s3://bucket/table")

    @patch("api.services.spark_connect.SparkSession")
    def test_drop_table_uses_spark_catalog(self, spark_session):
        spark = spark_session.builder.remote.return_value.getOrCreate.return_value
        spark.sql.return_value.collect.return_value = [
            Mock(**{"asDict.return_value": {"tableName": "events"}})
        ]

        SparkConnectCatalog("sc://spark:15002").drop_table("events", "curated")

        spark_session.builder.remote.assert_called_once_with("sc://spark:15002")
        self.assertEqual(
            [call.args[0] for call in spark.sql.call_args_list],
            [
                "SHOW TABLES IN `lake`.`curated`",
                "DROP TABLE `lake`.`curated`.`events`",
            ],
        )

    @patch("api.services.spark_connect.SparkSession")
    def test_drop_table_reports_missing_table(self, spark_session):
        spark = spark_session.builder.remote.return_value.getOrCreate.return_value
        spark.sql.return_value.collect.return_value = []

        with self.assertRaisesRegex(LookupError, "curated.events"):
            SparkConnectCatalog("sc://spark:15002").drop_table("events", "curated")

        self.assertEqual(spark.sql.call_count, 1)

    @patch("api.services.spark_connect.SparkSession")
    def test_write_dataframe_applies_overwrite_once(self, spark_session):
        spark = spark_session.builder.remote.return_value.getOrCreate.return_value
        dataframe = Mock()

        SparkConnectCatalog("sc://spark:15002").write(
            "events", "curated", dataframe, mode="overwrite"
        )

        spark_session.builder.remote.assert_called_once_with("sc://spark:15002")
        spark.createDataFrame.assert_not_called()
        dataframe.writeTo.assert_called_once_with("`lake`.`curated`.`events`")
        dataframe.writeTo.return_value.overwrite.assert_called_once()

    @patch("api.services.spark_connect.SparkSession")
    def test_create_mode_rejects_table_with_snapshot(self, spark_session):
        spark = spark_session.builder.remote.return_value.getOrCreate.return_value
        spark.sql.return_value.collect.return_value = [object()]
        dataframe = Mock()

        with self.assertRaisesRegex(ValueError, "Table already contains data"):
            SparkConnectCatalog().write("events", "curated", dataframe, mode="create")

        spark.sql.assert_called_once_with(
            "SELECT 1 FROM `lake`.`curated`.`events`.snapshots LIMIT 1"
        )
        spark.createDataFrame.assert_not_called()
        dataframe.writeTo.assert_not_called()

    def test_spark_types_cover_supported_arrow_primitives(self):
        types = (
            (pa.bool_(), "BOOLEAN"),
            (pa.int32(), "INT"),
            (pa.int64(), "BIGINT"),
            (pa.float32(), "FLOAT"),
            (pa.float64(), "DOUBLE"),
            (pa.string(), "STRING"),
            (pa.timestamp("us"), "TIMESTAMP_NTZ"),
            (pa.timestamp("us", tz="UTC"), "TIMESTAMP_LTZ"),
        )

        for dtype, expected in types:
            with self.subTest(dtype=dtype):
                self.assertEqual(
                    _spark_type(ColumnDefinition("value", dtype)), expected
                )

    def test_unsupported_arrow_type_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Unsupported Spark SQL type"):
            _spark_type(ColumnDefinition("value", pa.list_(pa.int32())))


if __name__ == "__main__":
    unittest.main()
