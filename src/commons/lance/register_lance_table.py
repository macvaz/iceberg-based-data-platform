"""Register an existing Lance table in a Directory Catalog."""

import argparse

from lance_namespace.errors import (
    NamespaceAlreadyExistsError,
    TableAlreadyExistsError,
)
from lance_namespace_urllib3_client.models.create_namespace_request import (
    CreateNamespaceRequest,
)
from lance_namespace_urllib3_client.models.describe_table_request import (
    DescribeTableRequest,
)
from lance_namespace_urllib3_client.models.list_tables_request import ListTablesRequest
from lance_namespace_urllib3_client.models.register_table_request import (
    RegisterTableRequest,
)

from commons.lance.catalog import build_catalog, load_env_file, required_env
from commons.lance.table_metadata import get_table_metadata


def register_lance_table(
    namespace: str = "curated",
    dataset: str = "aggregated_risk",
) -> object:
    """Register an existing Lance table in the catalog."""
    load_env_file()

    bucket = required_env("LANCE_CATALOG_BUCKET")

    catalog = build_catalog()
    table_metadata = get_table_metadata(dataset, namespace)
    table_relative_location = (
        f"{namespace}/{dataset}"
        if table_metadata.partition_columns
        else f"{namespace}/{dataset}.lance"
    )
    table_location = f"s3://{bucket}/catalog/{table_relative_location}"

    try:
        catalog.create_namespace(
            CreateNamespaceRequest(
                id=[namespace],
                mode="create",
                properties=table_metadata.namespace_properties,
            )
        )
        print(f"Created namespace: {namespace}")
    except NamespaceAlreadyExistsError:
        print(f"Namespace already exists: {namespace}")

    try:
        catalog.register_table(
            RegisterTableRequest(
                id=[namespace, dataset],
                location=table_relative_location,
                mode="create",
            )
        )
    except TableAlreadyExistsError:
        print(f"Table already registered: {namespace}.{dataset}")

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
    parser.add_argument("--dataset", default="aggregated_risk", help="Dataset name")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    register_lance_table(args.namespace, args.dataset)


if __name__ == "__main__":
    main()
