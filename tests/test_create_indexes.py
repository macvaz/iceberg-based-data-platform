import unittest
from unittest.mock import call, patch

import pyarrow as pa

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.lance.create_indexes import create_index


class CreateIndexesTests(unittest.TestCase):
    @patch("commons.lance.create_indexes.LanceCatalog")
    @patch("commons.lance.create_indexes.get_table_definition")
    def test_unpartitioned_indexes_use_definition_columns(
        self, get_definition, catalog_type
    ):
        get_definition.return_value = TableDefinition(
            name="example",
            columns=(ColumnDefinition("value", pa.int64()),),
            index_columns=("value",),
        )
        dataset = catalog_type.return_value.open_dataset.return_value

        result = create_index("example", "curated")

        self.assertIs(result, dataset)
        catalog_type.assert_called_once_with("curated")
        catalog_type.return_value.open_dataset.assert_called_once_with("example")
        catalog_type.return_value.get_location.assert_called_once_with("example")
        dataset.create_scalar_index.assert_called_once_with(
            "value", "BTREE", replace=True
        )
        catalog_type.return_value.open_partition.assert_not_called()

    @patch("commons.lance.create_indexes.LanceCatalog")
    @patch("commons.lance.create_indexes.get_table_definition")
    def test_partitioned_indexes_open_the_requested_partition(
        self, get_definition, catalog_type
    ):
        get_definition.return_value = TableDefinition(
            name="example",
            columns=(
                ColumnDefinition("value", pa.int64()),
                ColumnDefinition("month", pa.int64()),
            ),
            index_columns=("value",),
            partition_columns=("month",),
        )
        dataset = catalog_type.return_value.open_partition.return_value

        result = create_index("example", "curated", partition_value="202603")

        self.assertIs(result, dataset)
        catalog_type.return_value.open_partition.assert_called_once_with(
            "example", "202603"
        )
        catalog_type.return_value.get_partition_location.assert_called_once_with(
            "example", "202603"
        )
        dataset.create_scalar_index.assert_has_calls(
            [call("value", "BTREE", replace=True)]
        )
        catalog_type.return_value.open_dataset.assert_not_called()

    @patch("commons.lance.create_indexes.get_table_definition")
    def test_partitioned_index_update_requires_partition_value(self, get_definition):
        get_definition.return_value = TableDefinition(
            name="example",
            columns=(
                ColumnDefinition("value", pa.int64()),
                ColumnDefinition("month", pa.int64()),
            ),
            index_columns=("value",),
            partition_columns=("month",),
        )

        with self.assertRaisesRegex(ValueError, "partition_value is required"):
            create_index("example")

    @patch("commons.lance.create_indexes.get_table_definition")
    def test_unpartitioned_index_update_rejects_partition_value(self, get_definition):
        get_definition.return_value = TableDefinition(
            name="example",
            columns=(ColumnDefinition("value", pa.int64()),),
            index_columns=("value",),
        )

        with self.assertRaisesRegex(ValueError, "is not partitioned"):
            create_index("example", partition_value="202603")


if __name__ == "__main__":
    unittest.main()
