import os
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import pyarrow as pa

from commons.iceberg import IcebergCatalog
from commons.iceberg import catalog as iceberg_catalog_module


class IcebergCatalogTests(unittest.TestCase):
    def test_compose_uses_the_rest_fixture_catalog(self):
        compose_file = Path(__file__).resolve().parents[1] / "docker" / "compose.yaml"
        compose = compose_file.read_text()
        catalog_uri = "http://iceberg-catalog:8181"

        self.assertIn("image: apache/iceberg-rest-fixture:1.10.1", compose)
        self.assertIn(f'ICEBERG_CATALOG_URI: "{catalog_uri}"', compose)
        with patch.dict(os.environ, {"ICEBERG_CATALOG_URI": catalog_uri}):
            properties = iceberg_catalog_module._catalog_properties()
        self.assertEqual(properties["type"], "rest")
        self.assertEqual(properties["uri"], catalog_uri)

    def test_host_default_uses_local_rest_fixture(self):
        with (
            patch.object(iceberg_catalog_module, "load_env_file"),
            patch.dict(os.environ, {}, clear=True),
        ):
            properties = iceberg_catalog_module._catalog_properties()
        self.assertEqual(properties["type"], "rest")
        self.assertEqual(properties["uri"], "http://127.0.0.1:8181")

    def test_configure_duckdb_s3_uses_project_storage_settings(self):
        connection = unittest.mock.Mock()
        storage = {
            "endpoint": "https://s3.example.test:9000",
            "aws_access_key_id": "access-key",
            "aws_secret_access_key": "secret-key",
            "region": "test-region",
        }
        with patch.object(
            iceberg_catalog_module, "get_s3_storage_options", return_value=storage
        ):
            IcebergCatalog().configure_duckdb_s3(connection)

        sql, parameters = connection.execute.call_args.args
        self.assertIn("URL_STYLE 'path', USE_SSL true", sql)
        self.assertEqual(
            parameters,
            ["access-key", "secret-key", "test-region", "s3.example.test:9000"],
        )

    def test_unpartitioned_write_registers_staged_files(self):
        catalog = IcebergCatalog()
        table = MagicMock()
        table.metadata.location = "file:///warehouse/events"
        table.current_snapshot.return_value = None
        reader = pa.RecordBatchReader.from_batches(
            pa.schema([pa.field("value", pa.int64())]),
            [pa.record_batch([[1]], names=["value"])],
        )
        transaction = table.transaction.return_value.__enter__.return_value
        with (
            patch.object(catalog, "load_table", return_value=table),
            patch.object(
                catalog,
                "_stage_parquet_files",
                return_value=["file:///warehouse/events/data/one.parquet"],
            ),
        ):
            result = catalog.write("events", reader, mode="create")

        self.assertIs(result, table)
        transaction.add_files.assert_called_once_with(
            ["file:///warehouse/events/data/one.parquet"]
        )

    def test_default_parquet_target_is_128_mib(self):
        self.assertEqual(
            iceberg_catalog_module.PARQUET_TARGET_FILE_SIZE_BYTES,
            128 * 1024 * 1024,
        )


if __name__ == "__main__":
    unittest.main()
