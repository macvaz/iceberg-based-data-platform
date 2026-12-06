"""Generate synthetic rows and write them to a registered Lance table."""

from __future__ import annotations

import argparse
import calendar
import datetime as dt
import random

import lance
import pyarrow as pa

from commons.data_generator import FieldValues, generate_table
from commons.datamodel.definitions import TableDefinition, get_table_definition
from commons.lance.catalog import LanceCatalog, get_lance_storage_options


def _default_field_values(
    definition: TableDefinition,
    row_count: int,
    seed: int | None,
    fixed_values: dict[str, object] | None = None,
) -> FieldValues:
    """Build bounded sample domains for columns without declared code domains."""
    rng = random.Random(seed)
    domain_size = max(1, min(row_count, 256))
    values: dict[str, list[object]] = {}
    fixed_values = fixed_values or {}

    for column in definition.columns:
        if column.domain:
            continue
        if column.name in fixed_values:
            values[column.name] = [fixed_values[column.name]]
            continue

        dtype = column.dtype
        if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
            prefix = column.name[: max(1, (column.length or 32) - 6)]
            field_values: list[object] = [
                f"{prefix}_{index:05d}" for index in range(domain_size)
            ]
            if column.length is not None:
                field_values = [
                    str(value)[-column.length :] for value in field_values
                ]
        elif pa.types.is_integer(dtype):
            bit_width = dtype.bit_width
            upper_bound = (1 << (bit_width - (0 if pa.types.is_unsigned_integer(dtype) else 1))) - 1
            upper_bound = min(upper_bound, 1_000_000)
            field_values = [rng.randint(0, upper_bound) for _ in range(domain_size)]
        elif pa.types.is_floating(dtype):
            field_values = [rng.random() * 1_000_000 for _ in range(domain_size)]
        elif pa.types.is_boolean(dtype):
            field_values = [False, True]
        elif pa.types.is_date(dtype):
            if "month" in fixed_values and column.name == "date_time":
                year, month_number = divmod(int(fixed_values["month"]), 100)
                days_in_month = calendar.monthrange(year, month_number)[1]
                field_values = [
                    dt.date(year, month_number, rng.randint(1, days_in_month))
                    for _ in range(domain_size)
                ]
            else:
                start_date = dt.date(2000, 1, 1)
                field_values = [
                    start_date + dt.timedelta(days=rng.randrange(0, 13_000))
                    for _ in range(domain_size)
                ]
        elif pa.types.is_timestamp(dtype):
            start = dt.datetime(2000, 1, 1)
            field_values = [
                start + dt.timedelta(seconds=rng.randrange(0, 1_000_000_000))
                for _ in range(domain_size)
            ]
        else:
            raise ValueError(
                f"Cannot synthesize values for {column.name!r} with type {dtype}; "
                "add a supported data type or declared code domain"
            )

        if column.nullable:
            field_values.append(None)
        values[column.name] = field_values

    return values


def generate_and_write(
    table_name: str,
    row_count: int,
    namespace: str = "curated",
    mode: str = "append",
    seed: int | None = None,
    month: int | None = None,
) -> lance.LanceDataset:
    """Generate a table by definition name and write it to its catalog location."""
    definition = get_table_definition(table_name)
    if definition.partition_columns:
        if definition.partition_columns != ("month",):
            raise ValueError(
                "Synthetic generation currently supports only a single 'month' partition"
            )
        if month is None:
            raise ValueError("--month is required for the partitioned aggregated_risk table")
        year, month_number = divmod(month, 100)
        if year < 1 or not 1 <= month_number <= 12:
            raise ValueError("--month must be in YYYYMM format")
        fixed_values = {"month": month}
    else:
        if month is not None:
            raise ValueError("--month can only be used with a month-partitioned table")
        fixed_values = {}

    field_values = _default_field_values(
        definition,
        row_count,
        seed,
        fixed_values=fixed_values,
    )
    table = generate_table(
        definition,
        field_values=field_values,
        row_count=row_count,
        seed=seed,
    )

    catalog = LanceCatalog(namespace)
    if definition.partition_columns:
        return catalog.write_partitioned_batch(
            table_name,
            partition_value=month,
            rows=table.to_pylist(),
            mode=mode,
        )

    location = catalog.get_location(table_name)
    return lance.write_dataset(
        table,
        location,
        schema=definition.to_schema(),
        mode=mode,
        storage_options=get_lance_storage_options(),
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("table", help="TableDefinition name (for example aggregated_risk)")
    parser.add_argument(
        "--rows",
        type=int,
        default=1_000,
        help="Number of rows to generate (default: 1000)",
    )
    parser.add_argument(
        "--namespace",
        default="curated",
        help="Registered Lance catalog namespace (default: curated)",
    )
    parser.add_argument(
        "--month",
        type=int,
        help="YYYYMM identity partition to write (required for aggregated_risk)",
    )
    parser.add_argument(
        "--mode",
        choices=("create", "append", "overwrite"),
        default="append",
        help="Lance write mode for the selected month partition (default: append)",
    )
    parser.add_argument("--seed", type=int, help="Seed for reproducible random values")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    if args.rows < 0:
        raise SystemExit("--rows must be zero or greater")

    dataset = generate_and_write(
        table_name=args.table,
        row_count=args.rows,
        namespace=args.namespace,
        mode=args.mode,
        seed=args.seed,
        month=args.month,
    )
    print(f"Wrote {args.rows:,} rows to {dataset.uri}")


if __name__ == "__main__":
    main()
