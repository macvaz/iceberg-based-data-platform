"""Public API and command-line entry point for Spark formula validations."""

from __future__ import annotations

import argparse
import os
from collections.abc import Mapping, Sequence
from pathlib import Path

from datamodel.modules.registry import ModuleDefinition
from pyspark.sql import DataFrame, SparkSession

from jobs.catalog.spark_session import (
    create_spark_connect_session as _create_spark_connect_session,
)
from jobs.date_utils import validate_file_date
from jobs.staging import application_staging_directory, module_staging_directory
from jobs.timing import report_execution_time
from jobs.validations.engine.catalog import (
    SPARK_CATALOG,
    _quote_identifier,
    _table_identifier,
)
from jobs.validations.engine.execution import _build_relation_frame, _run_rules
from jobs.validations.engine.expressions import (
    _as_column,
    _compile,
    _expression_column,
    _literal,
)
from jobs.validations.engine.formulas import (
    REQUIRED_COLUMNS,
    _FormulaRule,
    _load_formula_rules,
    _load_relations,
    _Relation,
    load_formulas,
)
from jobs.validations.engine.parser import (
    ColumnReference,
    ParsedExpression,
    parse_expression,
)
from jobs.validations.engine.record_level import split_record_level

__all__ = [
    "REQUIRED_COLUMNS",
    "SPARK_CATALOG",
    "ColumnReference",
    "ParsedExpression",
    "_FormulaRule",
    "_Relation",
    "_argument_parser",
    "_as_column",
    "_build_relation_frame",
    "_compile",
    "_create_spark_connect_session",
    "_expression_column",
    "_literal",
    "_load_formula_rules",
    "_load_relations",
    "_quote_identifier",
    "_run_rules",
    "_table_identifier",
    "create_spark_session",
    "load_formulas",
    "main",
    "parse_expression",
    "run_formulas",
    "run_validation",
    "split_record_level",
    "store_results",
    "submit",
]


def create_spark_session() -> SparkSession:
    """Connect to the Spark server that owns the ``iceberg_catalog`` catalog."""
    return _create_spark_connect_session(app_name="module-level-validations")


def run_validation(
    spark: SparkSession, validation_id: str, expression: str
) -> DataFrame:
    """Return the holder/fproceso rows that violate one rule."""
    return _run_rules(spark, [(validation_id, expression)])


def run_formulas(
    spark: SparkSession,
    formulas_csv: str | Path,
    file_date: str,
    application: str = "crg",
    *,
    module: ModuleDefinition | None = None,
    module_id: str | None = None,
    source_overrides: Mapping[tuple[str, str], DataFrame] | None = None,
) -> None:
    """Run a formula batch and replace the staged validation results dataset."""
    validate_file_date(file_date)
    formulas = _load_formula_rules(Path(formulas_csv), module_id=module_id)
    relations = (
        _load_relations() if any(rule.relation_id for rule in formulas) else None
    )
    store_results(
        spark,
        _run_rules(spark, formulas, relations, source_overrides=source_overrides),
        file_date,
        application=application,
        module=module,
    )


def store_results(
    spark: SparkSession,
    results: DataFrame,
    file_date: str,
    application: str = "crg",
    *,
    module: ModuleDefinition | None = None,
) -> None:
    """Replace date-scoped staged validation results without writing risk tables."""
    validate_file_date(file_date)
    bucket = os.getenv("ICEBERG_CATALOG_BUCKET", "lakehouse")
    app_directory, module_directory = (
        module_staging_directory(module)
        if module is not None
        else application_staging_directory(application)
    )
    results.write.mode("overwrite").parquet(
        f"s3a://{bucket}/staging/temp/{file_date}/"
        f"{app_directory}/{module_directory}/"
        "validaciones_modulos.parquet"
    )


def _argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Execute formula validations from a semicolon-delimited CSV."
    )
    parser.add_argument("formulas_csv", type=Path, help="CSV file containing formulas.")
    parser.add_argument(
        "--date",
        required=True,
        type=validate_file_date,
        help="Validation date in YYYYMMDD format.",
    )
    parser.add_argument(
        "--application",
        choices=("crg", "gtr"),
        default="crg",
        help="Application whose module validations are being run (default: crg).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run validations and store holder/fproceso violations as Parquet."""
    args = _argument_parser().parse_args(argv)
    with report_execution_time():
        spark = create_spark_session()
        try:
            spark.addTag("validations")
            run_formulas(
                spark, args.formulas_csv, args.date, application=args.application
            )
            app_directory, module_directory = application_staging_directory(
                args.application
            )
            print(
                "Stored holder/fproceso validation violations in "
                f"s3a://{os.getenv('ICEBERG_CATALOG_BUCKET', 'lakehouse')}"
                f"/staging/temp/{args.date}/"
                f"{app_directory}/{module_directory}/"
                "validaciones_modulos.parquet"
            )
            return 0
        finally:
            spark.stop()


def submit(argv: Sequence[str] | None = None) -> int:
    """Run as a Spark Connect client; server-side submit config owns resources."""
    return main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
