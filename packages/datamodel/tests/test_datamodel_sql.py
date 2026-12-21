import unittest

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.sql import create_table_ddl
from commons.datamodel.types import array, int32, int64, string, timestamp


class IcebergSqlTests(unittest.TestCase):
    def test_create_table_ddl_uses_definition_and_qualified_catalog_name(self):
        definition = TableDefinition(
            name="event`log",
            columns=(
                ColumnDefinition("fproceso", int32()),
                ColumnDefinition("event_time", timestamp("us", timezone="UTC")),
                ColumnDefinition("event_name", string(), nullable=True),
            ),
            partition_columns=("fproceso",),
        )

        ddl = create_table_ddl(
            definition, "modeled.analytics", catalog="iceberg_catalog"
        )

        self.assertEqual(
            ddl,
            "CREATE TABLE IF NOT EXISTS `iceberg_catalog`.`modeled`.`analytics`.`event``log` "
            "(`fproceso` INT NOT NULL, `event_time` TIMESTAMP_LTZ NOT NULL, "
            "`event_name` STRING) USING iceberg PARTITIONED BY (`fproceso`)",
        )

    def test_create_table_ddl_supports_custom_catalog(self):
        definition = TableDefinition(
            name="events",
            columns=(ColumnDefinition("id", int64()),),
        )

        self.assertEqual(
            create_table_ddl(definition, "modeled", catalog="warehouse"),
            "CREATE TABLE IF NOT EXISTS `warehouse`.`modeled`.`events` "
            "(`id` BIGINT NOT NULL) USING iceberg",
        )

    def test_create_table_ddl_supports_array_columns(self):
        definition = TableDefinition(
            name="resultado_validaciones",
            columns=(
                ColumnDefinition("fproceso", int32()),
                ColumnDefinition("holder_id", string()),
                ColumnDefinition("violated_validations", array(string())),
            ),
        )

        self.assertEqual(
            create_table_ddl(definition, "modeled", catalog="iceberg_catalog"),
            "CREATE TABLE IF NOT EXISTS `iceberg_catalog`.`modeled`.`resultado_validaciones` "
            "(`fproceso` INT NOT NULL, `holder_id` STRING NOT NULL, "
            "`violated_validations` ARRAY<STRING> NOT NULL) USING iceberg",
        )


if __name__ == "__main__":
    unittest.main()
