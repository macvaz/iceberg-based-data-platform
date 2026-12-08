import os
import tempfile
import unittest
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from unittest.mock import MagicMock, patch

import pyarrow as pa

from commons.datamodel.definitions import (
    ColumnDefinition,
    TableDefinition,
    get_table_definition,
)
from commons.iceberg import IcebergCatalog
from commons.iceberg import catalog as iceberg_catalog_module


@contextmanager
def local_sql_catalog(directory: Path):
    """Use an isolated SQL catalog for table-operation unit tests."""
    with patch.object(
        iceberg_catalog_module,
        "_catalog_properties",
        return_value={
            "type": "sql",
            "uri": f"sqlite:///{directory / 'catalog.db'}",
            "warehouse": str(directory / "warehouse"),
        },
    ):
        yield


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

    def test_local_sql_catalog_registers_and_drops_definition_table(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with local_sql_catalog(root):
                definition = replace(
                    get_table_definition("aggregated_risk"), format="iceberg"
                )
                catalog = IcebergCatalog("test_namespace")

                table = catalog.register_table(definition)
                self.assertEqual(catalog.list_tables(), [definition.name])
                self.assertTrue(catalog.table_exists(definition.name))
                self.assertEqual(
                    table.schema().column_names,
                    [column.name for column in definition.columns],
                )
                self.assertEqual(
                    [field.name for field in table.spec().fields],
                    list(definition.partition_columns),
                )
                self.assertEqual(
                    catalog.register_table(definition).name(),
                    ("test_namespace", definition.name),
                )

                catalog.drop_table(definition.name)
                self.assertFalse(catalog.table_exists(definition.name))
                self.assertEqual(catalog.list_tables(), [])

    def test_load_table_reports_stale_catalog_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with local_sql_catalog(root):
                definition = replace(
                    get_table_definition("aggregated_risk"), format="iceberg"
                )
                catalog = IcebergCatalog("test_namespace")
                table = catalog.register_table(definition)
                metadata_path = Path(table.metadata_location.removeprefix("file://"))
                metadata_path.unlink()

                with self.assertRaisesRegex(
                    RuntimeError,
                    r"registered, but its metadata file is missing.*different REST catalog or warehouse",
                ) as context:
                    catalog.load_table(definition.name)

                self.assertIsInstance(context.exception.__cause__, FileNotFoundError)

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
                catalog, "_stage_parquet_files", return_value=["file:///warehouse/events/data/one.parquet"]
            ),
        ):
            result = catalog.write("events", reader, mode="create")

        self.assertIs(result, table)
        transaction.add_files.assert_called_once_with(
            ["file:///warehouse/events/data/one.parquet"]
        )

    def test_partitioned_writes_keep_batches_bounded_and_preserve_modes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            definition = TableDefinition(
                name="events",
                columns=(
                    ColumnDefinition("month", pa.int64()),
                    ColumnDefinition("value", pa.int64()),
                ),
                partition_columns=("month",),
                format="iceberg",
            )
            schema = definition.to_schema()

            def reader_for(rows):
                batches = [
                    pa.record_batch(
                        [[month for month, _ in rows_chunk], [value for _, value in rows_chunk]],
                        schema=schema,
                    )
                    for rows_chunk in rows
                ]
                return pa.RecordBatchReader.from_batches(schema, batches)

            with (
                local_sql_catalog(root),
                patch.object(
                    iceberg_catalog_module,
                    "PARQUET_TARGET_FILE_SIZE_BYTES",
                    1024 * 1024,
                ),
            ):
                catalog = IcebergCatalog("test_namespace")
                catalog.register_table(definition)

                catalog.write(
                    "events",
                    reader_for([[(202601, 1)], [(202601, 2)]]),
                    mode="append",
                )
                table = catalog.load_table("events")
                self.assertEqual(
                    sorted(table.scan().to_arrow().column("value").to_pylist()),
                    [1, 2],
                )
                self.assertEqual(len(list(table.scan().plan_files())), 1)

                catalog.write(
                    "events",
                    reader_for([[(202602, 3)], [(202602, 4)]]),
                    mode="overwrite",
                )
                table = catalog.load_table("events")
                self.assertEqual(
                    sorted(table.scan().to_arrow().column("value").to_pylist()),
                    [3, 4],
                )
                self.assertEqual(len(list(table.scan().plan_files())), 1)
                with self.assertRaisesRegex(ValueError, "Table already contains data"):
                    catalog.write("events", reader_for([[(202603, 5)]]), mode="create")

    def test_default_parquet_target_is_128_mib(self):
        self.assertEqual(
            iceberg_catalog_module.PARQUET_TARGET_FILE_SIZE_BYTES,
            128 * 1024 * 1024,
        )


if __name__ == "__main__":
    unittest.main()
