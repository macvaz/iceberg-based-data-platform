"""Convert a Parquet dataset to Lance."""

import argparse
from urllib.parse import urlparse

import lance
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from commons.datamodel.aggregated_risk.table import AGGREGATED_RISK_TABLE
from commons.lance.catalog import (
    LanceCatalog,
    get_lance_storage_options,
    load_env_file,
    required_env,
)


def build_parquet_filesystem() -> pafs.S3FileSystem:
    """Build a PyArrow S3 filesystem using the project object-store settings."""
    load_env_file()
    endpoint = required_env("AWS_ENDPOINT_URL_S3")
    parsed_endpoint = urlparse(endpoint)
    endpoint_override = parsed_endpoint.netloc if parsed_endpoint.scheme else endpoint
    return pafs.S3FileSystem(
        access_key=required_env("AWS_ACCESS_KEY_ID"),
        secret_key=required_env("AWS_SECRET_ACCESS_KEY"),
        region=required_env("AWS_REGION"),
        endpoint_override=endpoint_override,
    )


def resolve_parquet_source(source: str | None, table_name: str) -> str:
    """Resolve a Parquet S3 URI from a table name or explicit URI."""
    load_env_file()
    if source is None:
        bucket = required_env("LANCE_CATALOG_BUCKET")
        return f"s3://{bucket}/staging/parquet/{table_name}.parquet"

    parsed = urlparse(source)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError("Parquet source must be an S3 URI: s3://BUCKET/KEY")
    return source


def convert_from_parquet(
    source: str | None,
    table_name: str = AGGREGATED_RISK_TABLE.name,
    namespace: str = "curated",
    partition_value: object | None = None,
    mode: str = "create",
) -> lance.LanceDataset:
    """Convert a Parquet file to a catalog-resolved Lance table on S3."""
    source_uri = resolve_parquet_source(source, table_name)
    parsed_source = urlparse(source_uri)
    source_path = parsed_source.path.lstrip("/")
    table = pq.read_table(
        f"{parsed_source.netloc}/{source_path}",
        filesystem=build_parquet_filesystem(),
    )
    catalog = LanceCatalog(namespace)

    if catalog.is_partitioned(table_name):
        if partition_value is None:
            raise ValueError(
                f"--partition-value is required for partitioned table {table_name}"
            )
        return catalog.write_partitioned_batch(
            table_name,
            partition_value=partition_value,
            rows=table.to_pylist(),
            mode=mode,
        )

    if partition_value is not None:
        raise ValueError(f"Table {table_name} is not partitioned")

    location = catalog.get_location(table_name)
    return lance.write_dataset(
        table,
        location,
        schema=table.schema,
        mode=mode,
        storage_options=get_lance_storage_options(),
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "source",
        nargs="?",
        type=str,
        help="S3 URL of the Parquet file",
    )
    parser.add_argument(
        "--namespace", default="curated", help="Lance catalog namespace"
    )
    parser.add_argument(
        "--partition-value",
        type=int,
        help="Partition value for partitioned tables",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()

    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)

    dataset = convert_from_parquet(
        args.source,
        table_name=AGGREGATED_RISK_TABLE.name,
        namespace=args.namespace,
        partition_value=args.partition_value,
    )
    print(f"Created Lance dataset at {dataset.uri}")


if __name__ == "__main__":
    main()
