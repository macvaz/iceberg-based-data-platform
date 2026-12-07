import unittest
from unittest.mock import Mock

import pyarrow as pa

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from etl.iceberg_merge import replace_business_keys


class IcebergMergeTests(unittest.TestCase):
    def setUp(self):
        self.spark = Mock()
        self.source = Mock()
        self.source.columns = ["period", "account_id", "value", "source_only"]
        self.normalized_source = Mock()
        self.source.select.return_value = self.normalized_source
        self.changed_partitions = Mock()
        self.changed_keys = Mock()
        self.changed_partitions.distinct.return_value = self.changed_partitions
        self.changed_keys.distinct.return_value = self.changed_keys
        self.normalized_source.select.side_effect = [
            self.changed_partitions,
            self.changed_keys,
        ]
        self.target = Mock()
        self.target.columns = ["period", "account_id", "value"]
        self.spark.table.return_value = self.target
        self.affected_rows = Mock()
        self.retained_rows = Mock()
        self.target.join.return_value = self.affected_rows
        self.affected_rows.join.return_value = self.retained_rows
        self.table_definition = TableDefinition(
            name="events",
            format="iceberg",
            columns=(
                ColumnDefinition("period", pa.int32()),
                ColumnDefinition("account_id", pa.string()),
                ColumnDefinition("value", pa.int64()),
            ),
            business_key=("account_id", "period"),
            partition_columns=("period",),
        )

    def test_replaces_keys_and_overwrites_partitions_once(self):
        replace_business_keys(
            self.spark, self.source, "curated.events", self.table_definition
        )

        self.spark.table.assert_called_once_with("curated.events")
        self.source.select.assert_called_once_with("period", "account_id", "value")
        self.normalized_source.select.assert_any_call("period")
        self.normalized_source.select.assert_any_call("account_id", "period")
        self.target.join.assert_called_once()
        self.target.join.assert_called_once_with(
            self.changed_partitions,
            on=["period"],
            how="left_semi",
        )
        self.affected_rows.join.assert_called_once_with(
            self.changed_keys,
            on=["account_id", "period"],
            how="left_anti",
        )
        self.retained_rows.unionByName.assert_called_once_with(
            self.normalized_source
        )
        writer = self.retained_rows.unionByName.return_value.writeTo.return_value
        writer.overwritePartitions.assert_called_once_with()

    def test_rejects_source_missing_business_key(self):
        self.source.columns = ["period", "value"]

        with self.assertRaisesRegex(ValueError, "account_id"):
            replace_business_keys(
                self.spark, self.source, "curated.events", self.table_definition
            )

        self.source.select.assert_not_called()
        self.target.join.assert_not_called()

    def test_rejects_target_missing_business_key(self):
        self.target.columns = ["period", "value"]

        with self.assertRaisesRegex(ValueError, "account_id"):
            replace_business_keys(
                self.spark, self.source, "curated.events", self.table_definition
            )

        self.source.select.assert_not_called()
        self.target.join.assert_not_called()

    def test_rejects_source_missing_target_column(self):
        self.source.columns = ["period", "account_id"]

        with self.assertRaisesRegex(ValueError, "value"):
            replace_business_keys(
                self.spark, self.source, "curated.events", self.table_definition
            )

        self.target.join.assert_not_called()


if __name__ == "__main__":
    unittest.main()
