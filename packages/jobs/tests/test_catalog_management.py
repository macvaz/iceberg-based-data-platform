import unittest
from unittest.mock import Mock, patch

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import int32
from jobs.catalog.catalog_management import (
    CatalogTableNotFoundError,
    SparkCatalog,
)


class SparkCatalogTests(unittest.TestCase):
    @patch("jobs.catalog.catalog_management.SparkSession")
    def test_create_table_returns_location(self, spark_session):
        spark = spark_session.builder.getOrCreate.return_value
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

        location = SparkCatalog().create_table(definition, "curated")

        self.assertEqual(location, "s3://bucket/table")
        spark_session.builder.getOrCreate.assert_called_once_with()
        self.assertEqual(spark.sql.call_count, 3)
        self.assertIn(
            "CREATE NAMESPACE IF NOT EXISTS", spark.sql.call_args_list[0].args[0]
        )

    @patch("jobs.catalog.catalog_management.SparkSession")
    def test_drop_missing_table_raises(self, spark_session):
        spark = spark_session.builder.getOrCreate.return_value
        spark.sql.return_value.collect.return_value = []

        with self.assertRaises(CatalogTableNotFoundError):
            SparkCatalog().drop_table("events", "curated")

    @patch("jobs.catalog.catalog_management.SparkSession")
    def test_write_rejects_unknown_mode_before_connecting(self, spark_session):
        with self.assertRaisesRegex(ValueError, "Unsupported write mode"):
            SparkCatalog().write("events", "curated", Mock(), mode="replace")

        spark_session.builder.getOrCreate.assert_not_called()

    @patch("jobs.catalog.catalog_management.SparkSession")
    def test_uses_supplied_session_without_creating_another(self, spark_session):
        session = Mock()

        catalog = SparkCatalog(session)

        self.assertIs(catalog.spark, session)
        spark_session.builder.getOrCreate.assert_not_called()


if __name__ == "__main__":
    unittest.main()
