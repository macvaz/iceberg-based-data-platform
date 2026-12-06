"""Delete a table from the Lance Directory Catalog."""

from __future__ import annotations

import argparse

from lance_namespace_urllib3_client.models.drop_table_request import DropTableRequest

from commons.lance.catalog import build_catalog


def delete_lance_table(table: str, namespace: str = "curated") -> object:
    """Drop a named table from the selected catalog namespace."""
    catalog = build_catalog()
    return catalog.drop_table(DropTableRequest(id=[namespace, table]))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("table", help="Name of the table to delete")
    parser.add_argument(
        "--namespace",
        default="curated",
        help="Lance catalog namespace (default: curated)",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    delete_lance_table(args.table, args.namespace)
    print(f"Deleted table {args.namespace}.{args.table} from the Lance catalog")


if __name__ == "__main__":
    main()
