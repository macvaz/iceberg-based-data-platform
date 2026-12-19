import unittest

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.sql import create_table_ddl
from commons.datamodel.types import int32, int64, string, timestamp


class IcebergSqlTests(unittest.TestCase):
    def test_create_table_ddl_uses_definition_and_qualified_catalog_name(self):
        definition = TableDefinition(
            name="event`log",
            columns=(
                ColumnDefinition("month", int32()),
                ColumnDefinition("event_time", timestamp("us", timezone="UTC")),
                ColumnDefinition("event_name", string(), nullable=True),
            ),
            partition_columns=("month",),
        )

        ddl = create_table_ddl(definition, "curated.analytics", catalog="lake")

        self.assertEqual(
            ddl,
            "CREATE TABLE IF NOT EXISTS `lake`.`curated`.`analytics`.`event``log` "
            "(`month` INT NOT NULL, `event_time` TIMESTAMP_LTZ NOT NULL, "
            "`event_name` STRING) USING iceberg PARTITIONED BY (`month`)",
        )

    def test_create_table_ddl_supports_custom_catalog(self):
        definition = TableDefinition(
            name="events",
            columns=(ColumnDefinition("id", int64()),),
        )

        self.assertEqual(
            create_table_ddl(definition, "curated", catalog="warehouse"),
            "CREATE TABLE IF NOT EXISTS `warehouse`.`curated`.`events` "
            "(`id` BIGINT NOT NULL) USING iceberg",
        )


if __name__ == "__main__":
    unittest.main()
