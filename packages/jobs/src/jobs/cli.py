"""Command-line interface for ETL table operations."""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from commons.env import load_env_file
from datamodel.registry import get_table_definition
from datamodel.tables.aggregated_risk.constants import DEFAULT_FPROCESO

from jobs.catalog.catalog_management import SparkCatalog
from jobs.data_generator import (
    generate_and_merge,
    generate_and_write,
    generate_fixed_width_file,
)
from jobs.ingestion import ingest_module_i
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
        "--entity",
        required=True,
        help="Entity code written in the DI000 header.",
    )
    fixed_width.add_argument(
        "--module",
        required=True,
        help=(
            "Module identifier used under staging/input/entidad/<entity>/ "
            "(for example, I becomes modulo_i.txt)."
        ),
    )
    fixed_width.add_argument(
        "--records",
        type=int,
        required=True,
        metavar="COUNT",
        help=(
            "Number of records to generate for each of DI002 and DI003; "
            "one DI001 record is also generated."
        ),
    )
    fixed_width.add_argument("--seed", type=int)

    ingest = commands.add_parser(
        "ingest",
        aliases=("ingest-module-i",),
        help="Ingest a fixed-width CRG module text file.",
    )
    ingest.add_argument("source", help="Path or URI of the CRG module text file.")
    ingest.add_argument(
        "--module",
        choices=("I",),
        default="I",
        help="CRG module to ingest (currently supported: I).",
    )
    ingest.add_argument("--namespace", default="curated")
    ingest.add_argument(
        "--mode", choices=("append", "overwrite", "create"), default="append"
    )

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
    load_env_file()
    if args.command == "validation":
        return submit_validation([str(args.formulas_csv)])
    if args.command in ("ingest", "ingest-module-i"):
        # Module I is currently the only implemented fixed-width ingestion.
        counts = ingest_module_i(
            args.source,
            namespace=args.namespace,
            mode=args.mode,
        )
        for record_type, count in counts.items():
            print(f"Ingested {count} {record_type} records")
        return 0
    if args.command == "generate-fixed-width":
        destination = generate_fixed_width_file(
            args.module,
            entity=args.entity,
            risk_records=args.records,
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
