import os
import unittest
from unittest.mock import Mock, patch

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import int32
from jobs.catalog.catalog_management import (
    CatalogTableNotFoundError,
    SparkCatalog,
)
from jobs.catalog.spark_session import (
    create_spark_connect_session,
    create_spark_session,
)


class SparkCatalogTests(unittest.TestCase):
    def test_table_exists_uses_fully_qualified_catalog_name(self):
        session = Mock()
        session.catalog.tableExists.return_value = True

        exists = SparkCatalog(session).table_exists("events", "analytics.raw")

        self.assertTrue(exists)
        session.catalog.tableExists.assert_called_once_with(
            "`iceberg_catalog`.`analytics`.`raw`.`events`"
        )

    @patch("jobs.catalog.catalog_management.create_spark_connect_session")
    def test_create_table_returns_location(self, create_session):
        spark = create_session.return_value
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
            columns=(ColumnDefinition("fproceso", int32()),),
            partition_columns=("fproceso",),
        )

        location = SparkCatalog().create_table(definition, "modeled")

        self.assertEqual(location, "s3://bucket/table")
        create_session.assert_called_once_with()
        self.assertEqual(spark.sql.call_count, 3)
        self.assertIn(
            "CREATE NAMESPACE IF NOT EXISTS", spark.sql.call_args_list[0].args[0]
        )
        self.assertIn(
            "`iceberg_catalog`.`modeled`", spark.sql.call_args_list[0].args[0]
        )

    @patch("jobs.catalog.catalog_management.create_spark_connect_session")
    def test_drop_missing_table_raises(self, spark_session):
        spark = spark_session.return_value
        spark.sql.return_value.collect.return_value = []

        with self.assertRaises(CatalogTableNotFoundError):
            SparkCatalog().drop_table("events", "modeled")

    def test_truncate_table_deletes_rows_without_dropping_table(self):
        session = Mock()
        session.catalog.tableExists.return_value = True

        SparkCatalog(session).truncate_table("events", "analytics.raw")

        session.catalog.tableExists.assert_called_once_with(
            "`iceberg_catalog`.`analytics`.`raw`.`events`"
        )
        session.sql.assert_called_once_with(
            "DELETE FROM "
            "`iceberg_catalog`.`analytics`.`raw`.`events` WHERE TRUE"
        )

    def test_truncate_missing_table_raises_without_running_delete(self):
        session = Mock()
        session.catalog.tableExists.return_value = False

        with self.assertRaises(CatalogTableNotFoundError):
            SparkCatalog(session).truncate_table("events", "modeled")

        session.sql.assert_not_called()

    @patch("jobs.catalog.catalog_management.create_spark_connect_session")
    def test_write_rejects_unknown_mode_before_connecting(self, spark_session):
        with self.assertRaisesRegex(ValueError, "Unsupported write mode"):
            SparkCatalog().write("events", "modeled", Mock(), mode="replace")

        spark_session.assert_not_called()

    @patch("jobs.catalog.catalog_management.create_spark_connect_session")
    def test_uses_supplied_session_without_creating_another(self, spark_session):
        session = Mock()

        catalog = SparkCatalog(session)

        self.assertIs(catalog.spark, session)
        spark_session.assert_not_called()


class SparkSessionConfigurationTests(unittest.TestCase):
    @patch("jobs.catalog.spark_session.SparkSession")
    def test_create_session_configures_iceberg_catalog_as_a_rest_catalog(
        self, spark_session
    ):
        builder = Mock()
        builder.appName.return_value = builder
        builder.config.return_value = builder
        spark_session.builder = builder

        with patch.dict(
            "os.environ",
            {
                "ICEBERG_CATALOG_URI": "http://catalog.test",
                "PYSPARK_SUBMIT_ARGS": "--driver-memory 2g pyspark-shell",
            },
        ):
            create_spark_session()
            submit_args = os.environ["PYSPARK_SUBMIT_ARGS"]

        settings = dict(call.args for call in builder.config.call_args_list)
        self.assertEqual(
            settings["spark.sql.catalog.iceberg_catalog"],
            "org.apache.iceberg.spark.SparkCatalog",
        )
        self.assertEqual(settings["spark.sql.catalog.iceberg_catalog.type"], "rest")
        self.assertEqual(
            settings["spark.sql.catalog.iceberg_catalog.uri"], "http://catalog.test"
        )
        self.assertIn(
            "--packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,"
            "org.apache.iceberg:iceberg-aws-bundle:1.11.0",
            submit_args,
        )
        self.assertTrue(submit_args.endswith("pyspark-shell"))

    @patch("jobs.catalog.spark_session.SparkSession")
    def test_create_connect_session_uses_configured_remote_url(self, spark_session):
        builder = Mock()
        builder.remote.return_value = builder
        builder.appName.return_value = builder
        builder.getOrCreate.return_value = "session"
        spark_session.builder = builder

        with patch.dict("os.environ", {"SPARK_CONNECT_URL": "sc://spark:15002"}):
            session = create_spark_connect_session(app_name="test")

        self.assertEqual(session, "session")
        builder.remote.assert_called_once_with("sc://spark:15002")
        builder.appName.assert_called_once_with("test")
        builder.getOrCreate.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
