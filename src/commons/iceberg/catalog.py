"""SQLite-backed Iceberg catalog and table operations."""

from __future__ import annotations

import os
import shutil
import tempfile
import uuid
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import (
    NamespaceAlreadyExistsError,
    NoSuchNamespaceError,
    NoSuchTableError,
)
from pyiceberg.io.pyarrow import pyarrow_to_schema
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.table.name_mapping import MappedField, NameMapping
from pyiceberg.transforms import IdentityTransform

from commons.datamodel.definitions import TableDefinition
from commons.lance.catalog import (
    PROJECT_ROOT,
    get_lance_storage_options,
    load_env_file,
)

PARQUET_TARGET_FILE_SIZE_BYTES = 128 * 1024 * 1024


def _catalog_properties() -> dict[str, str]:
    """Build a local SQL catalog configuration, with optional S3 table storage."""
    load_env_file()
    uri = os.getenv(
        "ICEBERG_CATALOG_URI",
        f"sqlite:///{PROJECT_ROOT / 'docker' / 'iceberg_catalog.compose.db'}",
    )
    warehouse = os.getenv(
        "ICEBERG_WAREHOUSE",
        f"s3://{os.getenv('LANCE_CATALOG_BUCKET', 'lakehouse')}/iceberg",
    )
    properties = {"type": "sql", "uri": uri, "warehouse": warehouse}

    endpoint = os.getenv("AWS_ENDPOINT_URL_S3")
    access_key = os.getenv("AWS_ACCESS_KEY_ID")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
    if endpoint and access_key and secret_key:
        properties.update(
            {
                "s3.endpoint": endpoint,
                "s3.access-key-id": access_key,
                "s3.secret-access-key": secret_key,
                "s3.region": os.getenv("AWS_REGION", "us-east-1"),
                "s3.allow-http": "true",
                "s3.remote-signing": "false",
            }
        )
    return properties


def iceberg_schema(definition: TableDefinition):
    """Convert the Arrow table definition to an Iceberg schema."""
    name_mapping = NameMapping(
        [
            MappedField(field_id=index, names=[column.name])
            for index, column in enumerate(definition.columns, start=1)
        ]
    )
    return pyarrow_to_schema(
        definition.to_schema(),
        name_mapping=name_mapping,
        downcast_ns_timestamp_to_us=True,
    )


def iceberg_partition_spec(definition: TableDefinition, schema: Any) -> PartitionSpec:
    """Build an identity partition spec from the definition's partition columns."""
    fields = []
    for position, name in enumerate(definition.partition_columns):
        source_id = schema.find_field(name).field_id
        fields.append(
            PartitionField(
                source_id=source_id,
                field_id=1000 + position,
                transform=IdentityTransform(),
                name=name,
            )
        )
    return PartitionSpec(*fields)


class IcebergCatalog:
    """Manage Iceberg tables through a SQLite SQL catalog."""

    def __init__(self, namespace: str = "curated") -> None:
        self.namespace = namespace
        self._catalog: Catalog | None = None

    def get_catalog(self) -> Catalog:
        if self._catalog is None:
            self._catalog = load_catalog("default", **_catalog_properties())
        return self._catalog

    def configure_duckdb_s3(self, connection: Any) -> None:
        """Configure a DuckDB connection to access the project Iceberg data in S3."""
        storage = get_lance_storage_options()
        endpoint_url = storage["endpoint"]
        endpoint = endpoint_url.removeprefix("http://").removeprefix("https://")
        use_ssl = endpoint_url.startswith("https://")
        connection.execute(
            "CREATE OR REPLACE SECRET iceberg_s3 ("
            "TYPE S3, KEY_ID ?, SECRET ?, REGION ?, ENDPOINT ?, "
            f"URL_STYLE 'path', USE_SSL {str(use_ssl).lower()})",
            [
                storage["aws_access_key_id"],
                storage["aws_secret_access_key"],
                storage["region"],
                endpoint,
            ],
        )

    def list_tables(self) -> list[str]:
        catalog = self.get_catalog()
        try:
            return [identifier[-1] for identifier in catalog.list_tables(self.namespace)]
        except (ValueError, NoSuchNamespaceError, NoSuchTableError):
            return []

    def table_exists(self, table_name: str) -> bool:
        return self.get_catalog().table_exists((self.namespace, table_name))

    def load_table(self, table_name: str):
        try:
            return self.get_catalog().load_table((self.namespace, table_name))
        except FileNotFoundError as error:
            raise RuntimeError(
                f"Iceberg table {self.namespace}.{table_name} is registered, "
                "but its metadata file is missing. The SQL catalog may be out "
                "of sync with the object store, or this process may be using "
                "a different catalog database."
            ) from error

    def get_location(self, table_name: str) -> str:
        try:
            return self.load_table(table_name).metadata.location
        except NoSuchTableError as error:
            raise RuntimeError(
                f"Catalog table not found: {self.namespace}.{table_name}"
            ) from error

    def create_table(self, definition: TableDefinition):
        catalog = self.get_catalog()
        try:
            catalog.create_namespace(self.namespace)
        except NamespaceAlreadyExistsError:
            pass
        schema = iceberg_schema(definition)
        return catalog.create_table(
            (self.namespace, definition.name),
            schema=schema,
            partition_spec=iceberg_partition_spec(definition, schema),
        )

    def register_table(self, definition: TableDefinition):
        """Create an empty catalog table, or return its existing registration."""
        if self.table_exists(definition.name):
            return self.load_table(definition.name)
        return self.create_table(definition)

    def drop_table(self, table_name: str) -> None:
        self.get_catalog().drop_table((self.namespace, table_name))

    def write(
        self, table_name: str, batches: pa.RecordBatchReader, mode: str = "append"
    ):
        """Write batches to target-sized Parquet files without materializing all rows."""
        if mode not in {"append", "overwrite", "create"}:
            raise ValueError(f"Unsupported write mode: {mode}")

        table = self.load_table(table_name)
        if mode == "create" and table.current_snapshot() is not None:
            raise ValueError(
                f"Table already contains data: {self.namespace}.{table_name}; "
                "use append or overwrite"
            )

        # Staging files lets both partitioned and unpartitioned tables use the
        # same actual-Parquet-size target. add_files reads each file's metadata;
        # row batches are never accumulated into a table in memory.
        with table.transaction() as transaction:
            if mode == "overwrite":
                transaction.overwrite(pa.Table.from_batches([], schema=batches.schema))

            file_paths = self._stage_parquet_files(table, batches)
            if file_paths:
                transaction.add_files(file_paths)
        return table

    @staticmethod
    def _stage_parquet_files(table: Any, batches: pa.RecordBatchReader) -> list[str]:
        """Write bounded local Parquet files, then copy them to table storage."""
        file_paths: list[str] = []
        table_location = table.metadata.location.rstrip("/")

        with tempfile.TemporaryDirectory(prefix="iceberg-parquet-") as directory:
            file_index = 0
            local_path: str | None = None
            writer: pq.ParquetWriter | None = None

            def start_file() -> None:
                nonlocal file_index, local_path, writer
                local_path = os.path.join(directory, f"part-{file_index:05d}.parquet")
                file_index += 1
                writer = pq.ParquetWriter(
                    local_path,
                    batches.schema,
                    compression="zstd",
                )

            def finish_file() -> None:
                nonlocal local_path, writer
                if writer is None or local_path is None:
                    return
                writer.close()
                writer = None

                file_path = f"{table_location}/data/{uuid.uuid4().hex}.parquet"
                output = table.io.new_output(file_path)
                with open(local_path, "rb") as source, output.create() as destination:
                    shutil.copyfileobj(source, destination)
                file_paths.append(file_path)
                local_path = None

            try:
                for batch in batches:
                    if writer is None:
                        start_file()
                    writer.write_batch(batch)
                    if os.path.getsize(local_path) >= PARQUET_TARGET_FILE_SIZE_BYTES:
                        finish_file()
                finish_file()
            finally:
                if writer is not None:
                    writer.close()

        return file_paths
