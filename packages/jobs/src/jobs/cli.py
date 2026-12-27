"""Command-line interface for ETL table operations."""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence
from pathlib import Path

from commons.datamodel.definitions import TableDefinition
from commons.env import load_env_file
from datamodel.defaults import DEFAULT_FPROCESO
from datamodel.modules.registry import (
    ModuleDefinition,
    list_module_definitions,
)
from datamodel.tables.registry import (
    get_table_definition,
    list_table_definitions_by_namespace,
)

from jobs.catalog.catalog_management import SparkCatalog
from jobs.data_generator import (
    generate_and_merge,
    generate_and_write,
    generate_fixed_width_file,
)
from jobs.date_utils import validate_file_date
from jobs.etls.consolidate import consolidate_module
from jobs.etls.ingestion import ingest
from jobs.etls.prepare_declarations import (
    prepare_declarations,
    write_invalid_declarations,
)
from jobs.etls.reports import generate_report
from jobs.staging import application_staging_directory
from jobs.timing import report_execution_time
from jobs.validations.engine.validation import submit as submit_validation

MODULE_VALIDATION_FORMULAS = (
    Path(__file__).parent / "validations" / "formulas" / "module-level.csv"
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="jobs",
        description="Create, drop, and populate registered Iceberg tables.",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    create = commands.add_parser("create-table", help="Create a registered table.")
    create.add_argument("table_name", help="Name of a registered table definition.")
    create.add_argument("--namespace", default="modeled")

    commands.add_parser(
        "sync-tables",
        aliases=("sync_tables",),
        help="Create all registered tables in their data-model namespaces.",
    )

    drop = commands.add_parser("drop-table", help="Drop a catalog table.")
    drop.add_argument("table_name", help="Name of the catalog table to drop.")
    drop.add_argument("--namespace", default="modeled")

    drop_all = commands.add_parser(
        "drop-tables", help="Drop every catalog table and its data in a namespace."
    )
    drop_all.add_argument("namespace", help="Namespace whose catalog tables to drop.")

    truncate = commands.add_parser(
        "truncate",
        help="Remove all rows and clean up data files for tables in a namespace.",
    )
    truncate.add_argument(
        "namespace", help="Namespace whose registered tables should be emptied."
    )

    generate = commands.add_parser(
        "generate-data", help="Generate and write synthetic table data."
    )
    generate.add_argument("table_name", help="Name of a registered table definition.")
    generate.add_argument("--row-count", type=int, required=True)
    generate.add_argument("--namespace", default="modeled")
    generate.add_argument(
        "--mode", choices=("append", "overwrite", "create"), default="append"
    )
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
            "Module identifier included in the output filename "
            "(for example, I becomes i)."
        ),
    )
    fixed_width.add_argument(
        "--date",
        required=True,
        help="File date in YYYYMMDD format; used as the output directory.",
    )
    fixed_width.add_argument(
        "--submission",
        type=int,
        default=1,
        help="Submission number used in the output filename (default: 1).",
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
    fixed_width.add_argument(
        "--wrong-records",
        type=int,
        default=0,
        metavar="COUNT",
        help=(
            "Number of unmatched DI001, DI002, and DI003 records to generate "
            "for each record type."
        ),
    )
    ingest = commands.add_parser(
        "ingest",
        help="Replace only the selected module's raw tables from declarations Parquet.",
    )
    ingest.add_argument(
        "source",
        nargs="?",
        help=(
            "Path or URI of a declarations Parquet dataset "
            "(defaults to the date-scoped declarations dataset when --date is set)."
        ),
    )
    ingest.add_argument(
        "--date",
        help=(
            "Date in YYYYMMDD format; when source is omitted, reads "
            "the date-scoped declarations dataset for --module."
        ),
    )
    ingest.add_argument(
        "--module",
        choices=tuple(
            definition.display_name for definition in list_module_definitions()
        ),
        default="Modulo_I",
        help="Module definition for the declarations to ingest (default: Modulo_I).",
    )

    load = commands.add_parser(
        "collect",
        aliases=["prepare-declarations"],
        help="Collect declared fields from source files and write Parquet.",
    )
    load.add_argument(
        "--source",
        default="s3://lakehouse/staging/input/",
        help=(
            "Input file, directory, glob expression, or object-store prefix "
            "(defaults to s3://lakehouse/staging/input/)."
        ),
    )
    load.add_argument(
        "--date",
        required=True,
        help="Only load files inside this YYYYMMDD date directory.",
    )
    load.add_argument(
        "--module",
        choices=tuple(
            definition.display_name for definition in list_module_definitions()
        ),
        default="Modulo_I",
        help="Module definition to extract (default: Modulo_I).",
    )
    load.add_argument(
        "--output",
        help=(
            "Parquet destination (defaults to "
            "s3a://<bucket>/staging/temp/<date>/<APP>/<MODULE>/declaraciones.parquet)."
        ),
    )

    merge = commands.add_parser(
        "merge", help="Generate 1,000 synthetic rows and merge them into a table."
    )
    merge.add_argument("table_name", help="Name of a registered table definition.")
    merge.add_argument("--namespace", default="modeled")
    merge.add_argument(
        "--fproceso",
        type=int,
        default=None,
        help=f"Partition fproceso in YYYYMM format (defaults to {DEFAULT_FPROCESO}).",
    )

    validate = commands.add_parser(
        "validate-modules", help="Execute module-level formula validations."
    )
    validate.add_argument(
        "--date",
        required=True,
        type=validate_file_date,
        help="Validation date in YYYYMMDD format.",
    )
    validate.add_argument(
        "--application",
        choices=("crg", "gtr"),
        default="crg",
        help="Application whose module validations are being run (default: crg).",
    )
    detailed = commands.add_parser(
        "consolidate", help="Consolidate a module into its configured datamarts."
    )
    detailed.add_argument(
        "--date",
        required=True,
        type=validate_file_date,
        help="Validation date in YYYYMMDD format.",
    )
    detailed.add_argument(
        "--module",
        required=True,
        choices=tuple(
            definition.display_name for definition in list_module_definitions()
        ),
        help="Module definition whose consolidation plugins are executed.",
    )
    detailed.add_argument(
        "--application",
        choices=("crg", "gtr"),
        help=(
            "Application whose validation results are consumed "
            "(defaults to --module's application)."
        ),
    )
    detailed.add_argument("--source-namespace", default="raw")
    detailed.add_argument(
        "--target-namespace",
        default=None,
        help="Override the destination namespaces declared by the module.",
    )

    reports = commands.add_parser(
        "reports", help="Write a detailed or aggregated holder report as Parquet."
    )
    reports.add_argument("fproceso", type=int, help="Reporting period in YYYYMM format.")
    reports.add_argument("codigo_titular", help="Holder code.")
    reports.add_argument("type", choices=("detailed", "aggregated"))
    return parser


def _table_definitions_by_namespace() -> tuple[tuple[str, TableDefinition], ...]:
    """Use the YAML registry's namespaces for table synchronization and truncation."""
    return list_table_definitions_by_namespace()


def _module_definition_by_display_name(module_name: str) -> ModuleDefinition:
    """Resolve a registered module using its displayed (business) name."""
    for definition in list_module_definitions():
        if definition.display_name == module_name:
            return definition
    raise ValueError(f"Unknown module: {module_name}")


def _default_ingest_source(
    file_date: str | None, module_definition: ModuleDefinition
) -> str:
    """Resolve the declarations Parquet output when ingest has no source."""
    if file_date is None:
        raise ValueError("ingest requires a declarations Parquet source or --date")
    app_directory, module_directory = application_staging_directory(
        module_definition.application
    )
    bucket = os.getenv("ICEBERG_CATALOG_BUCKET", "lakehouse")
    return (
        f"s3a://{bucket}/staging/temp/{file_date}/"
        f"{app_directory}/{module_directory}/declaraciones.parquet"
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Run an ETL table operation."""
    args = _parser().parse_args(argv)
    with report_execution_time():
        load_env_file()
        return _run_command(args)


def _run_command(args: argparse.Namespace) -> int:
    """Dispatch a parsed command inside the shared execution timer."""
    if args.command == "validate-modules":
        return submit_validation(
            [
                str(MODULE_VALIDATION_FORMULAS),
                "--date",
                args.date,
                "--application",
                args.application,
            ]
        )
    if args.command == "consolidate":
        module_definition = _module_definition_by_display_name(args.module)
        if (
            args.application is not None
            and args.application != module_definition.application
        ):
            raise ValueError(
                f"Module {args.module} belongs to application "
                f"{module_definition.application}, not {args.application}"
            )
        results = consolidate_module(
            file_date=args.date,
            module=module_definition,
            source_namespace=args.source_namespace,
            target_namespace=args.target_namespace,
        )
        for destination in results:
            print(f"Merged validated data into {destination}")
        return 0
    if args.command == "reports":
        destination = generate_report(
            args.fproceso,
            args.codigo_titular,
            args.type,
        )
        print(f"Wrote {args.type} report to {destination}")
        return 0
    if args.command == "ingest":
        module_definition = _module_definition_by_display_name(args.module)
        source = args.source or _default_ingest_source(args.date, module_definition)
        if args.source is None:
            invalid_source = write_invalid_declarations(source)
            print(f"Wrote invalid declarations to {invalid_source}")
        catalog = SparkCatalog()
        for table_name in dict.fromkeys(module_definition.raw_tables.values()):
            catalog.delete_table_rows(table_name, "raw")
        try:
            counts = ingest(
                source,
                module_definition,
                namespace="raw",
                mode="append",
                catalog=catalog,
                file_date=args.date,
            )
        except ValueError as error:
            raise ValueError(f"Failed to ingest source {source}: {error}") from error
        for record_type, count in counts.items():
            print(f"Ingested {count} {record_type} records from {source}")
        return 0
    if args.command in ("collect", "prepare-declarations"):
        destination = prepare_declarations(
            args.source,
            module_definition=_module_definition_by_display_name(args.module),
            file_date=args.date,
            output_path=args.output,
        )
        print(f"Wrote declared file fields to {destination}")
        return 0
    if args.command in ("sync-tables", "sync_tables"):
        catalog = SparkCatalog()
        for namespace, definition in _table_definitions_by_namespace():
            if catalog.table_exists(definition.name, namespace):
                print(f"Table {namespace}.{definition.name} already exists; skipping")
                continue
            location = catalog.create_table(definition, namespace)
            print(f"Created {namespace}.{definition.name} at {location}")
        return 0
    if args.command == "drop-tables":
        table_names = SparkCatalog().drop_tables(args.namespace)
        for table_name in table_names:
            print(f"Dropped {args.namespace}.{table_name}")
        if not table_names:
            print(f"No tables found in {args.namespace}")
        return 0
    if args.command == "truncate":
        catalog = SparkCatalog()
        for namespace, definition in _table_definitions_by_namespace():
            if namespace != args.namespace:
                continue
            catalog.truncate_table(definition.name, namespace)
            print(f"Truncated and cleaned data files for {namespace}.{definition.name}")
        return 0
    if args.command == "generate-fixed-width":
        destination = generate_fixed_width_file(
            args.module,
            entity=args.entity,
            file_date=args.date,
            submission=args.submission,
            risk_records=args.records,
            wrong_records=args.wrong_records,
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
            fproceso=args.fproceso,
        )
        print(f"Merged 1,000 generated rows into {args.namespace}.{args.table_name}")
    else:
        generate_and_write(
            args.table_name,
            row_count=args.row_count,
            namespace=args.namespace,
            mode=args.mode,
            fproceso=args.fproceso,
        )
        print(
            f"Wrote {args.row_count} generated rows to "
            f"{args.namespace}.{args.table_name}"
        )
    return 0


def reports_main(argv: Sequence[str] | None = None) -> int:
    """Run holder reporting as a standalone console command."""
    return main(["reports", *(sys.argv[1:] if argv is None else argv)])


def prepare_declarations_main(argv: Sequence[str] | None = None) -> int:
    """Run declared file extraction as a standalone console command."""
    return main(["collect", *(sys.argv[1:] if argv is None else argv)])


def collect_main(argv: Sequence[str] | None = None) -> int:
    """Run declaration collection as a standalone console command."""
    return main(["collect", *(sys.argv[1:] if argv is None else argv)])


def drop_tables_main(argv: Sequence[str] | None = None) -> int:
    """Drop every catalog table and its data as a standalone console command."""
    return main(["drop-tables", *(sys.argv[1:] if argv is None else argv)])


if __name__ == "__main__":
    raise SystemExit(main())
