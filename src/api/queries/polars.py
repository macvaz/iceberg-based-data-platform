"""Compare Lance and Parquet scalar lookups with Polars."""

import time
from collections.abc import Callable
from pathlib import Path

import polars as pl

from commons.datamodel.aggregated_risk.table import AGGREGATED_RISK_TABLE
from commons.lance.catalog import load_env_file, required_env

from .base import QueryBase


class PolarsQuery(QueryBase):
    """Execute and compare Lance and Parquet lookups with Polars."""

    def query(
        self,
        scanner: Callable[..., pl.LazyFrame],
        dataset_path: str | Path,
        column_values: dict[str, object],
        indexes: list[str],
        fields: list[str] | None = None,
    ) -> tuple[pl.DataFrame, float]:
        started_at = time.perf_counter()
        frame_query = scanner(dataset_path)
        for column, value in column_values.items():
            frame_query = frame_query.filter(pl.col(column) == value)
        frame_query = frame_query.sort(indexes)
        if fields is not None:
            frame_query = frame_query.select([*fields])

        frame = frame_query.collect()
        elapsed = time.perf_counter() - started_at
        return frame, elapsed

    def format_read_details(
        self,
        name: str,
        dataset_path: str | Path,
        frame: pl.DataFrame,
        elapsed: float,
    ) -> None:
        print(f"Dataset ({name}): {dataset_path}", flush=True)
        print(f"Execution time ({name}): {elapsed:.3f}s", flush=True)
        print(f"Rows ({name}): {frame.height}", flush=True)
        print(f"Columns ({name}): {frame.width}", flush=True)
        print(
            f"Estimated data size ({name}): {self.format_bytes(frame.estimated_size('b'))}",
            flush=True,
        )

    def main(self) -> None:
        args = self.build_parser().parse_args()
        indexes = self.parse_indexes(args.indexes)
        fields = self.parse_fields(args.fields)
        column_values = self.parse_column_values(indexes, args.values)
        print(column_values, flush=True)

        load_env_file()
        parquet_location = (
            f"s3://{required_env('LANCE_CATALOG_BUCKET')}"
            f"/staging/parquet/{AGGREGATED_RISK_TABLE.name}.parquet"
        )

        selected_formats: list[tuple[str, str | Path, Callable[..., pl.LazyFrame]]] = []
        if args.lance is not None:
            lance_location = self.get_lance_location(
                args.lance, args.namespace, column_values
            )
            lance_dataset = self.open_lance_dataset(
                args.lance, args.namespace, column_values
            )
            selected_formats.append(
                ("Lance", lance_location, lambda _path: pl.scan_lance(lance_dataset))
            )
        if args.parquet is not None:
            storage = self.get_lance_storage_options()
            selected_formats.append(
                (
                    "Parquet",
                    parquet_location,
                    lambda path: pl.scan_parquet(
                        path,
                        storage_options={
                            "aws_access_key_id": storage["aws_access_key_id"],
                            "aws_secret_access_key": storage["aws_secret_access_key"],
                            "endpoint_url": storage["endpoint"],
                            "region": storage["region"],
                            "allow_http": "true",
                        },
                    ),
                )
            )
        if not selected_formats:
            lance_location = self.get_lance_location(
                AGGREGATED_RISK_TABLE.name, args.namespace, column_values
            )
            lance_dataset = self.open_lance_dataset(
                AGGREGATED_RISK_TABLE.name, args.namespace, column_values
            )
            selected_formats.append(
                ("Lance", lance_location, lambda _path: pl.scan_lance(lance_dataset))
            )

        results: dict[str, tuple[pl.DataFrame, float]] = {}
        for name, dataset_path, scanner in selected_formats:
            frame, elapsed = self.query(
                scanner, dataset_path, column_values, indexes, fields
            )
            results[name] = (frame, elapsed)
            self.format_read_details(name, dataset_path, frame, elapsed)
            if name == "Lance" and isinstance(dataset_path, str):
                self.print_lance_analysis(dataset_path, column_values, fields)

        if len(results) == 2:
            lance_frame = results["Lance"][0]
            parquet_frame = results["Parquet"][0]
            if not lance_frame.equals(parquet_frame):
                print("Rows differ.", flush=True)
                print(lance_frame)
                print(parquet_frame)
                raise SystemExit(1)

        for frame, _ in results.values():
            print(frame)


def main() -> None:
    PolarsQuery().main()


if __name__ == "__main__":
    main()
