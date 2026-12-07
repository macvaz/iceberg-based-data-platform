"""Create BTREE indexes on Lance dataset columns."""

import argparse
import time

import lance

from commons.datamodel.definitions import get_table_definition
from commons.lance.catalog import LanceCatalog


def create_index(
    dataset_name: str = "aggregated_risk",
    namespace: str = "curated",
    partition_value: object | None = None,
) -> lance.LanceDataset:
    """Create BTREE indexes declared by a table's TableDefinition."""
    definition = get_table_definition(dataset_name)
    columns = definition.index_columns
    if not columns:
        raise ValueError(
            f"TableDefinition {dataset_name!r} declares no index columns"
        )

    catalog = LanceCatalog(namespace)
    if definition.partition_columns:
        if len(definition.partition_columns) != 1:
            raise ValueError("Index updates support one identity partition column")
        if partition_value is None:
            raise ValueError(
                f"partition_value is required for partitioned table {dataset_name}"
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
        dataset.create_scalar_index(column, "BTREE", replace=True)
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
        default="aggregated_risk",
    )
    parser.add_argument(
        "--namespace",
        type=str,
        default="curated",
        help="Namespace of the Lance catalog",
    )
    parser.add_argument(
        "--partition-value",
        type=str,
        help="Partition value for partitioned tables",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    dataset = create_index(
        dataset_name=args.dataset,
        namespace=args.namespace,
        partition_value=args.partition_value,
    )
    print(f"Created BTREE indexes for '{args.dataset}' at {dataset.uri}")


if __name__ == "__main__":
    main()
