"""Standalone partitioned-read examples for Lance, Polars and DuckDB.

These examples intentionally live in the ETL area: they are experiments, not API
query behavior.  The catalog metadata determines how one identity partition is
located.  Each engine then applies the remaining filters or projections.
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable
from typing import Any

import duckdb
import lance
import polars as pl

from commons.lance.catalog import LanceCatalog, get_lance_storage_options


def resolved_partition(
    table_name: str,
    month: int,
    namespace: str,
) -> tuple[LanceCatalog, str]:
    """Resolve an identity partition explicitly from Lance table metadata."""
    catalog = LanceCatalog(namespace)
    partition_name, partition_value = catalog.get_partition_value(
        table_name,
        {"month": month},
    )
    if partition_name != "month":
        raise RuntimeError(
            f"Unexpected partition column for this experiment: {partition_name}"
        )
    return catalog, catalog.get_partition_location(table_name, partition_value)


def lance_filter(holder_id: str | None, month: int) -> str:
    filters = ["`month` = " + str(month)]
    if holder_id is not None:
        escaped_holder_id = holder_id.replace("\\", "\\\\").replace("'", "\\'")
        filters.append(f"`holder_id` = '{escaped_holder_id}'")
    return " AND ".join(filters)


def read_native(
    location: str,
    month: int,
    holder_id: str | None,
) -> tuple[Any, float]:
    """Read the explicitly selected partition with the Lance native scanner."""
    dataset = lance.dataset(
        location,
        storage_options=get_lance_storage_options(),
    )
    started = time.perf_counter()
    table = dataset.scanner(filter=lance_filter(holder_id, month)).to_table()
    return table, time.perf_counter() - started


def read_polars(
    location: str,
    month: int,
    holder_id: str | None,
) -> tuple[pl.DataFrame, float]:
    """Read the partition through Lance and continue with Polars lazy filtering."""
    dataset = lance.dataset(
        location,
        storage_options=get_lance_storage_options(),
    )
    frame = pl.scan_lance(
        dataset,
        storage_options=get_lance_storage_options(),
    )
    frame = frame.filter(pl.col("month") == month)
    if holder_id is not None:
        frame = frame.filter(pl.col("holder_id") == holder_id)

    started = time.perf_counter()
    result = frame.collect()
    return result, time.perf_counter() - started


def read_duckdb(
    location: str,
    month: int,
    holder_id: str | None,
) -> tuple[Any, float]:
    """Use Lance as the partition reader, then execute SQL through DuckDB.

    This does not assert that DuckDB itself can discover or open Lance partition
    directories.  Lance opens the explicit partition and exposes an Arrow table;
    DuckDB performs SQL projection, filtering and sorting on that Arrow result.
    """
    dataset = lance.dataset(
        location,
        storage_options=get_lance_storage_options(),
    )
    arrow_table = dataset.scanner(filter=lance_filter(holder_id, month)).to_table()

    started = time.perf_counter()
    connection = duckdb.connect()
    connection.register("partition_result", arrow_table)
    conditions = [f"month = {month}"]
    if holder_id is not None:
        escaped_holder_id = holder_id.replace("'", "''")
        conditions.append(f"holder_id = '{escaped_holder_id}'")
    sql = (
        "SELECT month, holder_id, drawn_total_keur "
        "FROM partition_result "
        "WHERE " + " AND ".join(conditions) + " "
        "ORDER BY holder_id, month"
    )
    result = connection.sql(sql).to_arrow_table()
    elapsed = time.perf_counter() - started
    connection.close()
    return result, elapsed


READERS: dict[str, Callable[..., tuple[Any, float]]] = {
    "native": read_native,
    "polars": read_polars,
    "duckdb": read_duckdb,
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", default="aggregated_risk")
    parser.add_argument("--namespace", default="curated")
    parser.add_argument("--month", type=int, required=True)
    parser.add_argument("--holder-id")
    parser.add_argument(
        "--engine",
        choices=("native", "polars", "duckdb", "all"),
        default="all",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    _, location = resolved_partition(args.table, args.month, args.namespace)

    print(f"Partition table: {args.namespace}.{args.table}")
    print(f"Partition location: {location}")
    print(
        f"month={args.month}"
        + (f", holder_id={args.holder_id}" if args.holder_id else "")
    )

    engines = list(READERS) if args.engine == "all" else [args.engine]
    for engine in engines:
        result, elapsed = READERS[engine](
            location,
            args.month,
            args.holder_id,
        )
        print(f"\n{engine} ({elapsed:.6f}s)")
        print(result)


if __name__ == "__main__":
    main()
