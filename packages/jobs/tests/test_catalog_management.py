import unittest
from unittest.mock import Mock, patch

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import int32
from jobs.catalog.catalog_management import (
    SparkConnectCatalog,
    SparkConnectTableNotFoundError,
)


class SparkConnectCatalogTests(unittest.TestCase):
    @patch("jobs.catalog.catalog_management.SparkSession")
    def test_create_table_returns_location(self, spark_session):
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
            columns=(ColumnDefinition("month", int32()),),
            partition_columns=("month",),
        )

        location = SparkConnectCatalog().create_table(definition, "curated")

        self.assertEqual(location, "s3://bucket/table")
        self.assertEqual(spark.sql.call_count, 3)
        self.assertIn(
            "CREATE NAMESPACE IF NOT EXISTS", spark.sql.call_args_list[0].args[0]
        )

    @patch("jobs.catalog.catalog_management.SparkSession")
    def test_drop_missing_table_raises(self, spark_session):
        spark = spark_session.builder.remote.return_value.getOrCreate.return_value
        spark.sql.return_value.collect.return_value = []

        with self.assertRaises(SparkConnectTableNotFoundError):
            SparkConnectCatalog().drop_table("events", "curated")

    @patch("jobs.catalog.catalog_management.SparkSession")
    def test_write_rejects_unknown_mode_before_connecting(self, spark_session):
        with self.assertRaisesRegex(ValueError, "Unsupported write mode"):
            SparkConnectCatalog().write("events", "curated", Mock(), mode="replace")

        spark_session.builder.remote.assert_not_called()


if __name__ == "__main__":
    unittest.main()
