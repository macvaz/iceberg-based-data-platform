"""Query Lance datasets using Lance directly and no Polars or DuckDB dependency.

Example:
    GET /tables/query?table_name=aggregated_risk&indexes=month&values=202603&fields=month,holder_id,date_time
"""

import time
from typing import Any

import lance

from commons.datamodel.aggregated_risk.table import AGGREGATED_RISK_TABLE

from .base import QueryBase


class NativeQuery(QueryBase):
    """Execute scalar lookups using Lance directly."""

    def __init__(self) -> None:
        self._datasets: dict[str, Any] = {}

    def get_dataset(self, dataset_location: str):
        """Open a catalog Lance dataset once and reuse it."""
        if dataset_location not in self._datasets:
            self._datasets[dataset_location] = lance.dataset(
                dataset_location,
                storage_options=self.get_lance_storage_options(),
            )
        return self._datasets[dataset_location]

    def query_lance(
        self,
        dataset_path: str,
        column_values: dict[str, object],
        indexes: list[str],
        fields: list[str] | None,
        limit: int | None = None,
    ) -> tuple[Any, float]:
        dataset = self.get_dataset(dataset_path)
        lance_filter = self.build_lance_filter(column_values)
        scanner_columns = (
            None if fields is None else list(dict.fromkeys([*fields, *indexes]))
        )

        started_at = time.perf_counter()
        scanner_options: dict[str, Any] = {
            "filter": lance_filter,
            "order_by": list(indexes),
        }
        if scanner_columns is not None:
            scanner_options["columns"] = scanner_columns
        if limit is not None:
            scanner_options["limit"] = limit

        scanner = dataset.scanner(**scanner_options)
        table = scanner.to_table()
        if fields is not None:
            table = table.select(fields)

        elapsed = time.perf_counter() - started_at
        return table, elapsed

    def format_read_details(
        self, dataset_path: str, table: Any, elapsed: float
    ) -> None:
        print(f"Dataset (Lance): {dataset_path}", flush=True)
        print(f"Execution time (Lance): {elapsed:.3f}s", flush=True)
        print(f"Rows (Lance): {table.num_rows}", flush=True)
        print(f"Columns (Lance): {table.num_columns}", flush=True)
        print(
            f"Estimated data size (Lance): {self.format_bytes(table.nbytes)}",
            flush=True,
        )

    def warm_up_indexes(
        self,
        dataset_path: str,
        indexes: list[str] | None = None,
    ) -> tuple[list[str], float]:
        """Preload Lance scalar indexes into the Lance index cache."""
        dataset = self.get_dataset(dataset_path)
        available = dataset.list_indices()

        if indexes:
            requested = set(indexes)
            selected = [
                index
                for index in available
                if index["name"] in requested
                or any(field in requested for field in index["fields"])
            ]
            selected_names = {index["name"] for index in selected}
            unknown = sorted(
                requested
                - {
                    item
                    for index in selected
                    for item in [index["name"], *index["fields"]]
                }
            )
            if unknown:
                raise ValueError(f"Unknown or unindexed columns: {', '.join(unknown)}")
        else:
            selected = available
            selected_names = {index["name"] for index in selected}

        started_at = time.perf_counter()
        print(
            f"Prewarming {len(selected)} Lance index(es) from {dataset_path}: "
            + ", ".join(sorted(selected_names)),
            flush=True,
        )
        for position, index in enumerate(selected, start=1):
            print(
                f"[{position}/{len(selected)}] Prewarming '{index['name']}'...",
                flush=True,
            )
            dataset.prewarm_index(index["name"])
        elapsed = time.perf_counter() - started_at

        return sorted(selected_names), elapsed

    def main(self) -> None:
        args = self.build_parser().parse_args()
        indexes = self.parse_indexes(args.indexes)
        fields = self.parse_fields(args.fields)
        column_values = self.parse_column_values(indexes, args.values)
        print(column_values, flush=True)

        dataset_name = (
            args.lance if args.lance is not None else AGGREGATED_RISK_TABLE.name
        )
        dataset_location = self.get_lance_location(
            dataset_name, args.namespace, column_values
        )

        table, elapsed = self.query_lance(
            dataset_location, column_values, indexes, fields
        )
        self.format_read_details(dataset_location, table, elapsed)
        self.print_lance_analysis(dataset_location, column_values, fields)
        print(table)


def main() -> None:
    NativeQuery().main()


if __name__ == "__main__":
    main()
