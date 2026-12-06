"""Create BTREE indexes on Lance dataset columns."""

import argparse
import time
from collections.abc import Sequence

import lance

from commons.datamodel.aggregated_risk.table import AGGREGATED_RISK_TABLE
from commons.lance.catalog import LanceCatalog


def create_index(
    dataset_name: str = AGGREGATED_RISK_TABLE.name,
    columns: Sequence[str] = AGGREGATED_RISK_TABLE.index_columns,
    namespace: str = "curated",
    partition_value: object | None = None,
) -> lance.LanceDataset:
    """Create BTREE indexes on a catalog-resolved Lance table or partition."""
    catalog = LanceCatalog(namespace)
    if catalog.is_partitioned(dataset_name):
        if partition_value is None:
            raise ValueError(
                f"--partition-value is required for partitioned table {dataset_name}"
            )
        dataset = catalog.open_partition(dataset_name, partition_value)
        dataset_location = catalog.get_partition_location(dataset_name, partition_value)
    else:
        if partition_value is not None:
            raise ValueError(f"Table {dataset_name} is not partitioned")
        dataset = catalog.open_dataset(dataset_name)
        dataset_location = catalog.get_location(dataset_name)

    operation_started = time.perf_counter()
    print(f"Creating {len(columns)} BTREE index(es) in {dataset_location}...", flush=True)

    for position, column in enumerate(columns, start=1):
        index_started = time.perf_counter()
        print(
            f"[{position}/{len(columns)}] Creating index for '{column}'...", flush=True
        )
        dataset.create_scalar_index(column, "BTREE")
        elapsed = time.perf_counter() - index_started
        print(
            f"[{position}/{len(columns)}] Created index for '{column}' in {elapsed:.3f}s",
            flush=True,
        )

    elapsed = time.perf_counter() - operation_started
    print(f"Index creation completed in {elapsed:.3f}s", flush=True)
    return dataset


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "dataset",
        nargs="?",
        type=str,
        default=AGGREGATED_RISK_TABLE.name,
    )
    parser.add_argument(
        "--columns",
        nargs="+",
        default=AGGREGATED_RISK_TABLE.index_columns,
        metavar="COLUMN",
        help="Columns to index (default: table index_columns)",
    )
    parser.add_argument(
        "--namespace",
        type=str,
        default="curated",
        help="Namespace of the Lance catalog",
    )
    parser.add_argument(
        "--partition-value",
        type=int,
        help="Partition value for partitioned tables",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    dataset = create_index(
        args.dataset, args.columns, args.namespace, args.partition_value
    )
    columns = ", ".join(args.columns)
    print(f"Created BTREE indexes on '{columns}' at {dataset.uri}")


if __name__ == "__main__":
    main()
