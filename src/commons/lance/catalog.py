"""Reusable Lance catalog and S3 dataset helpers."""

from __future__ import annotations

import os
from pathlib import Path

import lance
import pyarrow as pa
from lance.dataset import LanceDataset
from lance.namespace import DirectoryNamespace
from lance_namespace_urllib3_client.models.describe_table_request import (
    DescribeTableRequest,
)
from lance_namespace_urllib3_client.models.list_tables_request import ListTablesRequest

from commons.lance.table_metadata import get_table_metadata

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent.parent


def load_env_file(path: Path = PROJECT_ROOT / ".env") -> None:
    """Load KEY=VALUE entries from a project environment file without overriding values."""
    if not path.is_file():
        return
    for raw_line in path.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def required_env(name: str) -> str:
    """Get a required environment variable."""
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Required environment variable is missing: {name}")
    return value


def get_lance_storage_options() -> dict[str, str]:
    """Build Lance/S3 object-store options from the environment."""
    load_env_file()
    return {
        "endpoint": required_env("AWS_ENDPOINT_URL_S3"),
        "aws_access_key_id": required_env("AWS_ACCESS_KEY_ID"),
        "aws_secret_access_key": required_env("AWS_SECRET_ACCESS_KEY"),
        "region": required_env("AWS_REGION"),
        "allow_http": "true",
    }


def build_catalog() -> DirectoryNamespace:
    """Build the configured Lance Directory Catalog."""
    load_env_file()
    bucket = required_env("LANCE_CATALOG_BUCKET")
    return DirectoryNamespace(
        root=f"s3://{bucket}/catalog",
        manifest_enabled="true",
        dir_listing_enabled="true",
        **{
            "storage.endpoint": required_env("AWS_ENDPOINT_URL_S3"),
            "storage.aws_access_key_id": required_env("AWS_ACCESS_KEY_ID"),
            "storage.aws_secret_access_key": required_env("AWS_SECRET_ACCESS_KEY"),
            "storage.region": required_env("AWS_REGION"),
            "storage.allow_http": "true",
        },
    )


class LanceCatalog:
    """Discover and open Lance tables registered in a Directory Catalog."""

    def __init__(self, namespace: str = "curated") -> None:
        self.namespace = namespace
        self._catalog: DirectoryNamespace | None = None

    def get_catalog(self) -> DirectoryNamespace:
        if self._catalog is None:
            self._catalog = build_catalog()
        return self._catalog

    def list_tables(self) -> list[str]:
        response = self.get_catalog().list_tables(
            ListTablesRequest(id=[self.namespace])
        )
        return list(response.tables)

    def get_location(self, dataset_name: str) -> str:
        response = self.get_catalog().describe_table(
            DescribeTableRequest(
                id=[self.namespace, dataset_name],
                with_table_uri=True,
            )
        )
        location = response.table_uri or response.location
        if not location:
            raise RuntimeError(
                f"Catalog table not found: {self.namespace}.{dataset_name}"
            )
        return location

    def open_dataset(self, dataset_name: str) -> LanceDataset:
        return lance.dataset(
            self.get_location(dataset_name),
            storage_options=get_lance_storage_options(),
        )

    def get_partition_location(self, table_name: str, partition_value: object) -> str:
        """Build the S3 location for an identity partition."""
        metadata = get_table_metadata(table_name, self.namespace)
        if not metadata.partition_columns:
            raise RuntimeError(f"Table is not partitioned: {table_name}")
        partition = metadata.partition_columns[0]
        load_env_file()
        bucket = required_env("LANCE_CATALOG_BUCKET")
        return (
            f"s3://{bucket}/catalog/{metadata.namespace}/{table_name}/"
            f"{partition.name}={partition_value}.lance"
        )

    def open_partition(self, table_name: str, partition_value: object) -> LanceDataset:
        """Open one identity-partition Lance dataset."""
        location = self.get_partition_location(table_name, partition_value)
        return lance.dataset(location, storage_options=get_lance_storage_options())

    def write_partitioned_batch(
        self,
        table_name: str,
        partition_value: object,
        batches: pa.RecordBatchReader,
        mode: str = "append",
    ) -> LanceDataset:
        """Stream batches to one identity-partition dataset write."""
        metadata = get_table_metadata(table_name, self.namespace)
        if not metadata.partition_columns:
            raise RuntimeError(f"Table is not partitioned: {table_name}")

        partition = metadata.partition_columns[0]
        partition_index = batches.schema.get_field_index(partition.name)
        if partition_index < 0:
            raise RuntimeError(
                f"Partition column missing from schema: {partition.name}"
            )

        def validate_partition() -> object:
            for batch in batches:
                for value in batch.column(partition_index):
                    if value.as_py() != partition_value:
                        raise ValueError(
                            f"{partition.name} must equal {partition_value} "
                            "for this partition"
                        )
                yield batch

        validated_batches = pa.RecordBatchReader.from_batches(
            metadata.schema, validate_partition()
        )

        location = self.get_partition_location(table_name, partition_value)
        return lance.write_dataset(
            validated_batches,
            location,
            schema=metadata.schema,
            mode=mode,
            storage_options=get_lance_storage_options(),
        )

    def is_partitioned(self, table_name: str) -> bool:
        """Return whether table metadata declares explicit Lance partitions."""
        return bool(
            get_table_metadata(table_name, self.namespace).partition_columns
        )

    def get_partition_value(
        self,
        table_name: str,
        column_values: dict[str, object],
    ) -> tuple[str, object]:
        """Resolve the required partition column and value for one partition query."""
        metadata = get_table_metadata(table_name, self.namespace)
        if not metadata.partition_columns:
            raise RuntimeError(f"Table is not partitioned: {table_name}")

        if len(metadata.partition_columns) != 1:
            raise RuntimeError(
                f"Table {table_name} has multiple partition columns; explicit resolution is not implemented"
            )

        partition = metadata.partition_columns[0]
        if partition.partition_type != "identity":
            raise RuntimeError(
                f"Unsupported partition type for {table_name}: {partition.partition_type}"
            )
        if partition.name not in column_values:
            raise ValueError(
                f"Partition column '{partition.name}' is required when querying {table_name}"
            )
        return partition.name, column_values[partition.name]
