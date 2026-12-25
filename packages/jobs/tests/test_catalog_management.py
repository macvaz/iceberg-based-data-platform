import os
import unittest
from datetime import UTC, datetime, timedelta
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
        create_session.assert_called_once_with(
            app_name="iceberg-catalog-management"
        )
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

    def test_drop_tables_drops_every_table_in_namespace(self):
        session = Mock()
        tables = Mock()
        tables.collect.return_value = [
            Mock(**{"asDict.return_value": {"tableName": "di001"}}),
            Mock(**{"asDict.return_value": {"tableName": "di002"}}),
        ]
        session.sql.return_value = tables

        dropped = SparkCatalog(session).drop_tables("analytics.raw")

        self.assertEqual(dropped, ("di001", "di002"))
        self.assertEqual(
            session.sql.call_args_list[0].args[0],
            "SHOW TABLES IN `iceberg_catalog`.`analytics`.`raw`",
        )
        self.assertEqual(
            [call.args[0] for call in session.sql.call_args_list[1:]],
            [
                "DROP TABLE `iceberg_catalog`.`analytics`.`raw`.`di001` PURGE",
                "DROP TABLE `iceberg_catalog`.`analytics`.`raw`.`di002` PURGE",
            ],
        )

    def test_delete_table_rows_does_not_rewrite_or_clean_data_files(self):
        session = Mock()
        session.catalog.tableExists.return_value = True

        SparkCatalog(session).delete_table_rows("events", "analytics.raw")

        session.catalog.tableExists.assert_called_once_with(
            "`iceberg_catalog`.`analytics`.`raw`.`events`"
        )
        session.sql.assert_called_once_with(
            "DELETE FROM `iceberg_catalog`.`analytics`.`raw`.`events` WHERE TRUE"
        )

    def test_truncate_table_rewrites_expires_and_removes_orphans(self):
        session = Mock()
        session.catalog.tableExists.return_value = True
        session.sql.return_value.collect.return_value = [
            Mock(
                **{
                    "asDict.return_value": {
                        "col_name": "Location",
                        "data_type": "s3://warehouse/analytics/raw/events",
                    }
                }
            )
        ]

        SparkCatalog(session).truncate_table("events", "analytics.raw")

        session.catalog.tableExists.assert_called_once_with(
            "`iceberg_catalog`.`analytics`.`raw`.`events`"
        )
        self.assertEqual(session.sql.call_count, 5)
        self.assertEqual(
            session.sql.call_args_list[0].args[0],
            "DELETE FROM `iceberg_catalog`.`analytics`.`raw`.`events` WHERE TRUE",
        )
        rewrite_sql = session.sql.call_args_list[1].args[0]
        self.assertIn("CALL `iceberg_catalog`.system.rewrite_data_files(", rewrite_sql)
        self.assertIn("table => 'analytics.raw.events'", rewrite_sql)
        self.assertIn("'min-input-files', '1'", rewrite_sql)
        self.assertIn("'delete-file-threshold', '1'", rewrite_sql)
        expiration_sql = session.sql.call_args_list[2].args[0]
        self.assertIn("CALL `iceberg_catalog`.system.expire_snapshots(", expiration_sql)
        self.assertIn("table => 'analytics.raw.events'", expiration_sql)
        self.assertIn("older_than => TIMESTAMP '", expiration_sql)
        self.assertIn("retain_last => 1)", expiration_sql)
        orphan_cleanup_sql = session.sql.call_args_list[4].args[0]
        self.assertIn(
            "CALL `iceberg_catalog`.system.remove_orphan_files(",
            orphan_cleanup_sql,
        )
        self.assertIn("table => 'analytics.raw.events'", orphan_cleanup_sql)
        orphan_cutoff = datetime.strptime(
            orphan_cleanup_sql.split("older_than => TIMESTAMP '")[1].split("'")[0],
            "%Y-%m-%d %H:%M:%S",
        ).replace(tzinfo=UTC)
        now = datetime.now(UTC)
        self.assertLessEqual(now - orphan_cutoff, timedelta(days=3, seconds=2))
        self.assertGreaterEqual(now - orphan_cutoff, timedelta(days=3, seconds=-2))
        self.assertIn(
            "location => 's3a://warehouse/analytics/raw/events'",
            orphan_cleanup_sql,
        )
        self.assertIn("equal_schemes => map('s3a', 's3')", orphan_cleanup_sql)

    def test_truncate_succeeds_when_orphan_cleanup_fails(self):
        session = Mock()
        session.catalog.tableExists.return_value = True
        location_result = Mock()
        location_result.collect.return_value = [
            Mock(
                **{
                    "asDict.return_value": {
                        "col_name": "Location",
                        "data_type": "s3://warehouse/analytics/raw/events",
                    }
                }
            )
        ]
        session.sql.side_effect = [
            Mock(),
            Mock(),
            Mock(),
            location_result,
            RuntimeError("S3A path disappeared during orphan scan"),
        ]

        with self.assertLogs(
            "jobs.catalog.catalog_management", level="WARNING"
        ) as logs:
            SparkCatalog(session).truncate_table("events", "analytics.raw")

        self.assertIn("Truncation completed", logs.output[0])
        self.assertEqual(session.sql.call_count, 5)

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

    @patch("jobs.catalog.catalog_management.create_spark_connect_session")
    def test_lazily_creates_named_catalog_session(self, create_session):
        catalog = SparkCatalog()

        self.assertIs(catalog.spark, create_session.return_value)
        create_session.assert_called_once_with(
            app_name="iceberg-catalog-management"
        )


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
