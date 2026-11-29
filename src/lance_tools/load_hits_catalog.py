"""Upload and register the hits Lance table in a Directory Catalog."""

import argparse
import os
import subprocess
from pathlib import Path

from lance.namespace import DirectoryNamespace
from lance_namespace_urllib3_client.models.create_namespace_request import CreateNamespaceRequest
from lance_namespace_urllib3_client.models.describe_table_request import DescribeTableRequest
from lance_namespace_urllib3_client.models.list_tables_request import ListTablesRequest
from lance_namespace_urllib3_client.models.register_table_request import RegisterTableRequest

from constants import DATASET_NAME, PROJECT_ROOT, get_lance_dataset_path


def load_env_file(path: Path) -> None:
    """Load simple KEY=VALUE entries from a project environment file."""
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


def build_catalog(namespace: str) -> DirectoryNamespace:
    """Build the configured Lance Directory Catalog."""
    bucket = required_env("LANCE_CATALOG_BUCKET")
    endpoint = required_env("AWS_ENDPOINT_URL_S3")

    properties = {
        "root": f"s3://{bucket}/catalog",
        "manifest_enabled": "true",
        "dir_listing_enabled": "true",
        "storage.endpoint": endpoint,
        "storage.aws_access_key_id": required_env("AWS_ACCESS_KEY_ID"),
        "storage.aws_secret_access_key": required_env("AWS_SECRET_ACCESS_KEY"),
        "storage.region": required_env("AWS_REGION"),
        "storage.allow_http": "true",
    }
    return DirectoryNamespace(**properties)


def sync_to_s3(source: Path, destination: str, endpoint: str) -> None:
    """Upload a Lance table directory to SeaweedFS."""
    source = source.resolve()
    if not source.is_dir():
        raise FileNotFoundError(f"Lance dataset not found: {source}")

    command = [
        "aws",
        "--endpoint-url",
        endpoint,
        "s3",
        "sync",
        str(source),
        destination,
        "--delete",
    ]
    print("Uploading Lance table:", " ".join(command), flush=True)
    subprocess.run(command, check=True)


def load_hits_catalog(namespace: str = "curated", dataset: str = DATASET_NAME) -> object:
    """Upload and register one Lance table in the catalog."""
    load_env_file(PROJECT_ROOT / ".env")

    bucket = required_env("LANCE_CATALOG_BUCKET")
    endpoint = required_env("AWS_ENDPOINT_URL_S3")
    source = get_lance_dataset_path(dataset)
    table_location = f"s3://{bucket}/catalog/{namespace}/{dataset}.lance"

    sync_to_s3(source, table_location, endpoint)

    catalog = build_catalog(namespace)
    catalog.create_namespace(
        CreateNamespaceRequest(id=[namespace], mode="create")
    )
    catalog.register_table(
        RegisterTableRequest(
            id=[namespace, dataset],
            location=table_location,
        )
    )

    description = catalog.describe_table(
        DescribeTableRequest(id=[namespace, dataset], with_table_uri=True)
    )
    tables = catalog.list_tables(ListTablesRequest(id=[namespace]))

    print(f"Registered table {namespace}.{dataset}: {table_location}")
    print(description)
    print(tables)
    return description


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", default="curated", help="Catalog namespace")
    parser.add_argument("--dataset", default=DATASET_NAME, help="Dataset name")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    load_hits_catalog(args.namespace, args.dataset)


if __name__ == "__main__":
    main()
