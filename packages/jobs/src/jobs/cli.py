"""Command-line interface for ETL table operations."""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from datamodel.registry import get_table_definition
from datamodel.tables.aggregated_risk.constants import DEFAULT_FPROCESO

from jobs.catalog.catalog_management import SparkCatalog
from jobs.data_generator import (
    generate_and_merge,
    generate_and_write,
    generate_fixed_width_file,
)
from jobs.validations.engine.validation import submit as submit_validation


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="jobs",
        description="Create, drop, and populate registered Iceberg tables.",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    create = commands.add_parser("create-table", help="Create a registered table.")
    create.add_argument("table_name", help="Name of a registered table definition.")
    create.add_argument("--namespace", default="curated")

    drop = commands.add_parser("drop-table", help="Drop a catalog table.")
    drop.add_argument("table_name", help="Name of the catalog table to drop.")
    drop.add_argument("--namespace", default="curated")

    generate = commands.add_parser(
        "generate-data", help="Generate and write synthetic table data."
    )
    generate.add_argument("table_name", help="Name of a registered table definition.")
    generate.add_argument("--row-count", type=int, required=True)
    generate.add_argument("--namespace", default="curated")
    generate.add_argument(
        "--mode", choices=("append", "overwrite", "create"), default="append"
    )
    generate.add_argument("--seed", type=int)
    generate.add_argument(
        "--fproceso",
        type=int,
        help="Partition fproceso in YYYYMM format (required for fproceso-partitioned tables).",
    )

    fixed_width = commands.add_parser(
        "generate-fixed-width",
        help="Generate a fixed-width CRG Module I text file.",
    )
    fixed_width.add_argument(
        "output_name",
        help="Filename for the generated text under the bucket's staging prefix.",
    )
    fixed_width.add_argument(
        "--detail-count",
        action="append",
        default=[],
        metavar="RECORD_TYPE=COUNT",
        help=(
            "Number of records for a detail type (DIB01, DI001, DI002, DI003). "
            "May be repeated; unspecified types default to zero when any are given."
        ),
    )
    fixed_width.add_argument("--seed", type=int)

    merge = commands.add_parser(
        "merge", help="Generate 1,000 synthetic rows and merge them into a table."
    )
    merge.add_argument("table_name", help="Name of a registered table definition.")
    merge.add_argument("--namespace", default="curated")
    merge.add_argument("--seed", type=int)
    merge.add_argument(
        "--fproceso",
        type=int,
        default=None,
        help=f"Partition fproceso in YYYYMM format (defaults to {DEFAULT_FPROCESO}).",
    )

    validation = commands.add_parser(
        "validation", help="Execute formula validations from a CSV file."
    )
    validation.add_argument("formulas_csv", help="CSV file containing formulas.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run an ETL table operation."""
    args = _parser().parse_args(argv)
    if args.command == "validation":
        return submit_validation([str(args.formulas_csv)])
    if args.command == "generate-fixed-width":
        detail_counts = {}
        for specification in args.detail_count:
            try:
                record_type, raw_count = specification.split("=", 1)
                count = int(raw_count)
            except ValueError as error:
                raise SystemExit(
                    f"Invalid --detail-count {specification!r}; "
                    "expected RECORD_TYPE=COUNT"
                ) from error
            if record_type in detail_counts:
                raise SystemExit(f"Duplicate --detail-count for {record_type}")
            detail_counts[record_type] = count
        destination = generate_fixed_width_file(
            args.output_name,
            detail_counts=detail_counts if args.detail_count else None,
            seed=args.seed,
        )
        print(f"Wrote fixed-width records to {destination}")
    elif args.command == "create-table":
        definition = get_table_definition(args.table_name)
        location = SparkCatalog().create_table(definition, args.namespace)
        print(f"Created {args.namespace}.{args.table_name} at {location}")
    elif args.command == "drop-table":
        SparkCatalog().drop_table(args.table_name, args.namespace)
        print(f"Dropped {args.namespace}.{args.table_name}")
    elif args.command == "merge":
        generate_and_merge(
            args.table_name,
            namespace=args.namespace,
            seed=args.seed,
            fproceso=args.fproceso,
        )
        print(
            f"Merged 1,000 generated rows into {args.namespace}.{args.table_name}"
        )
    else:
        generate_and_write(
            args.table_name,
            row_count=args.row_count,
            namespace=args.namespace,
            mode=args.mode,
            seed=args.seed,
            fproceso=args.fproceso,
        )
        print(
            f"Wrote {args.row_count} generated rows to "
            f"{args.namespace}.{args.table_name}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
