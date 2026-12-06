"""Remove indexes from a Lance dataset."""

import argparse
import time
from collections.abc import Sequence

import lance

from commons.datamodel.aggregated_risk.table import AGGREGATED_RISK_TABLE
from commons.lance.catalog import LanceCatalog


def normalize_index_name(name: str) -> str:
    """Normalize an index name or indexed-column name."""
    return name if name.endswith("_idx") else f"{name}_idx"


def list_index_names(dataset: lance.LanceDataset) -> list[str]:
    """Return the names of indexes currently present in a Lance dataset."""
    return [item["name"] for item in dataset.list_indices()]


def drop_indexes(
    dataset_name: str = AGGREGATED_RISK_TABLE.name,
    names: Sequence[str] | None = None,
    namespace: str = "curated",
    partition_value: object | None = None,
) -> lance.LanceDataset:
    """Remove selected Lance indexes, or every index in a catalog dataset."""
    catalog = LanceCatalog(namespace)
    if catalog.is_partitioned(dataset_name):
        if partition_value is None:
            raise ValueError(
                f"--partition-value is required for partitioned table {dataset_name}"
            )
        dataset = catalog.open_partition(dataset_name, partition_value)
    else:
        if partition_value is not None:
            raise ValueError(f"Table {dataset_name} is not partitioned")
        dataset = catalog.open_dataset(dataset_name)

    existing_names = list_index_names(dataset)

    requested_names = (
        [normalize_index_name(name) for name in names] if names else existing_names
    )

    if not requested_names:
        print("No Lance indexes found.", flush=True)
        return dataset

    operation_started = time.perf_counter()
    print(
        f"Removing {len(requested_names)} Lance index(es) from {dataset_name}...",
        flush=True,
    )

    for position, index_name in enumerate(requested_names, start=1):
        if index_name not in existing_names:
            raise LookupError(f"Index not found: {index_name}")

        index_started = time.perf_counter()
        print(
            f"[{position}/{len(requested_names)}] Removing '{index_name}'...",
            flush=True,
        )
        dataset.drop_index(index_name)
        elapsed = time.perf_counter() - index_started
        print(
            f"[{position}/{len(requested_names)}] Removed '{index_name}' in {elapsed:.3f}s",
            flush=True,
        )

    elapsed = time.perf_counter() - operation_started
    print(f"Index removal completed in {elapsed:.3f}s", flush=True)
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
        "--indices",
        nargs="+",
        metavar="INDEX",
        help="Index names or indexed column names; omit to remove every index",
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
    dataset = drop_indexes(
        args.dataset,
        args.indices,
        args.namespace,
        args.partition_value,
    )
    remaining_names = list_index_names(dataset)
    remaining = ", ".join(remaining_names) if remaining_names else "none"
    print(f"Remaining Lance indexes: {remaining}")


if __name__ == "__main__":
    main()
