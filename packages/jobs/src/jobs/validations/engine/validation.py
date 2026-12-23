"""Public API and command-line entry point for Spark formula validations."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import lit, size

from jobs.catalog.spark_session import (
    create_spark_connect_session as _create_spark_connect_session,
)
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
from jobs.validations.engine.persistence import store_detailed_failures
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
    return _create_spark_connect_session(app_name="Running validations")


def run_validation(
    spark: SparkSession, validation_id: str, expression: str
) -> DataFrame:
    """Return the holder/fproceso rows that violate one rule."""
    return _run_rules(spark, [(validation_id, expression)])


def run_formulas(spark: SparkSession, formulas_csv: str | Path) -> None:
    """Run a formula batch and replace the modeled validation results table."""
    formulas = _load_formula_rules(Path(formulas_csv))
    relations = (
        _load_relations() if any(rule.relation_id for rule in formulas) else None
    )
    outcomes = _run_rules(
        spark, formulas, relations, include_passes=True
    ).localCheckpoint(eager=True)
    try:
        store_results(
            spark,
            outcomes.where(size("validaciones_incumplidas") > 0),
            evaluated_results=outcomes,
        )
    finally:
        outcomes.unpersist()


def store_results(
    spark: SparkSession,
    results: DataFrame,
    *,
    evaluated_results: DataFrame | None = None,
) -> None:
    """Keep modeled writes and also persist diagnostic IDs in detailed risk."""
    results.writeTo(_table_identifier("modeled", "resultado_validaciones")).overwrite(
        lit(True)
    )
    store_detailed_failures(
        evaluated_results if evaluated_results is not None else results
    )


def _argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Execute formula validations from a semicolon-delimited CSV."
    )
    parser.add_argument("formulas_csv", type=Path, help="CSV file containing formulas.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run validations and store holder/fproceso violations in Iceberg."""
    args = _argument_parser().parse_args(argv)
    spark = create_spark_session()
    try:
        spark.addTag("validations")
        run_formulas(spark, args.formulas_csv)
        print(
            "Stored holder/fproceso validation violations in "
            "modeled.resultado_validaciones"
        )
        return 0
    finally:
        spark.stop()


def submit(argv: Sequence[str] | None = None) -> int:
    """Run as a Spark Connect client; server-side submit config owns resources."""
    return main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
