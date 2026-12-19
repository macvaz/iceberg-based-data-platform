"""Execute formula CSV validations with Spark."""

from __future__ import annotations

import argparse
import csv
import os
import shutil
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from lark import Token, Tree
from pyspark.sql import SparkSession
from pyspark.sql.column import Column
from pyspark.sql.functions import coalesce, col, count, lit, when
from pyspark.sql.functions import sum as spark_sum

from jobs.validations.engine.parser import ColumnReference, parse_expression

SPARK_CATALOG = "lake"
REQUIRED_COLUMNS = ("VALIDATION_ID", "EXPRESSION")


@dataclass(frozen=True)
class ValidationResult:
    """Row counts produced by executing one validation formula."""

    validation_id: str
    total_rows: int
    failed_rows: int


def create_spark_session() -> SparkSession:
    """Create a local Spark session configured for the ``lake`` catalog."""
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS", "--driver-memory 2g pyspark-shell")

    bucket = os.getenv("ICEBERG_CATALOG_BUCKET", "lakehouse")
    iceberg_version = "1.11.0"
    iceberg_packages = (
        f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{iceberg_version},"
        f"org.apache.iceberg:iceberg-aws-bundle:{iceberg_version}"
    )
    return (
        SparkSession.builder.appName("validation")
        .master("local[2]")
        .config("spark.jars.packages", iceberg_packages)
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "rest")
        .config(
            "spark.sql.catalog.lake.uri",
            os.getenv("ICEBERG_CATALOG_URI", "http://127.0.0.1:8181"),
        )
        .config(
            "spark.sql.catalog.lake.warehouse",
            os.getenv("ICEBERG_WAREHOUSE", f"s3://{bucket}/iceberg"),
        )
        .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(
            "spark.sql.catalog.lake.s3.endpoint",
            os.getenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:8333"),
        )
        .config("spark.sql.catalog.lake.s3.path-style-access", "true")
        .getOrCreate()
    )


def _quote_identifier(identifier: str) -> str:
    return f"`{identifier.replace('`', '``')}`"


def _table_identifier(schema: str, table: str) -> str:
    namespace = ".".join(
        _quote_identifier(part) for part in schema.split(".")
    )
    return (
        f"{_quote_identifier(SPARK_CATALOG)}.{namespace}."
        f"{_quote_identifier(table)}"
    )


def _literal(node: Tree) -> object:
    token = node.children[0]
    if not isinstance(token, Token):
        raise TypeError(f"Invalid literal node: {node.data}")
    value = str(token)
    if node.data == "string":
        return value[1:-1].replace("\\'", "'").replace("\\\\", "\\")
    if node.data == "number":
        return float(value) if any(char in value for char in ".eE") else int(value)
    if node.data == "true":
        return True
    if node.data == "false":
        return False
    if node.data == "null":
        return None
    raise ValueError(f"Unsupported literal: {node.data}")


def _as_column(value: object) -> Column:
    if isinstance(value, Column):
        return value
    return lit(value)


def _compile(node: object) -> Column | object:
    """Compile the parser's allowlisted expression tree to Spark Columns."""
    if isinstance(node, ColumnReference):
        return col(_quote_identifier(node.attribute))
    if isinstance(node, Tree):
        name = str(node.data)
        children = [child for child in node.children if not isinstance(child, Token)]
        tokens = [child for child in node.children if isinstance(child, Token)]

        if name == "start":
            return _compile(children[0])
        if name in {"string", "number", "true", "false", "null"}:
            return _literal(node)
        if name in {"or_expr", "and_expr"}:
            left, right = map(_as_column, (_compile(children[0]), _compile(children[1])))
            return left | right if name == "or_expr" else left & right
        if name == "not_expr":
            return ~_as_column(_compile(children[0]))
        if name == "comparison":
            left, right = map(_as_column, (_compile(children[0]), _compile(children[1])))
            operator = str(tokens[0])
            operations = {
                "=": lambda: left == right,
                "!=": lambda: left != right,
                "<>": lambda: left != right,
                "<": lambda: left < right,
                "<=": lambda: left <= right,
                ">": lambda: left > right,
                ">=": lambda: left >= right,
            }
            return operations[operator]()
        if name in {"is_null", "is_not_null"}:
            value = _as_column(_compile(children[0]))
            return value.isNull() if name == "is_null" else value.isNotNull()
        if name in {"in_list", "not_in_list"}:
            value = _as_column(_compile(children[0]))
            values = [_compile(child) for child in children[1:]]
            result = value.isin(values)
            return ~result if name == "not_in_list" else result
        if name in {"between", "not_between"}:
            value, lower, upper = map(_as_column, map(_compile, children))
            result = value.between(lower, upper)
            return ~result if name == "not_between" else result
        if name in {"like", "not_like"}:
            value = _as_column(_compile(children[0]))
            pattern = _compile(children[1])
            result = value.like(str(pattern))
            return ~result if name == "not_like" else result
        raise ValueError(f"Unsupported expression node: {name}")
    return node


def _expression_column(expression: str) -> tuple[str, str, Column]:
    """Return the source table and Spark predicate for a single-table rule."""
    tree = parse_expression(expression)
    references = list(tree.scan_values(lambda value: isinstance(value, ColumnReference)))
    tables = {(ref.schema, ref.table) for ref in references}
    if len(tables) != 1:
        if not tables:
            raise ValueError("A validation expression must reference a table")
        raise ValueError(
            "Multi-table validations are not supported until formulas define "
            "an explicit join condition"
        )
    schema, table = next(iter(tables))
    # The frame is loaded in run_validation where the Spark session is available.
    return schema, table, _compile(tree)


def run_validation(
    spark: SparkSession, validation_id: str, expression: str
) -> ValidationResult:
    """Execute one rule; rows for which the predicate is not true fail."""
    schema, table, predicate = _expression_column(expression)
    table_name = _table_identifier(schema, table)
    dataframe = spark.table(table_name)
    predicate = _as_column(predicate)
    counts = dataframe.agg(
        count(lit(1)).alias("total_rows"),
        # A null predicate is not a successful validation.
        spark_sum(when(coalesce(predicate, lit(False)), lit(0)).otherwise(lit(1))).alias(
            "failed_rows"
        ),
    ).first()
    total_rows = int(counts["total_rows"])
    failed_rows = int(counts["failed_rows"] or 0)
    return ValidationResult(validation_id, total_rows, failed_rows)


def run_formulas(spark: SparkSession, formulas_csv: str | Path) -> list[ValidationResult]:
    """Read and execute all formulas in a semicolon-delimited CSV file."""
    path = Path(formulas_csv)
    with path.open(newline="", encoding="utf-8") as formulas_file:
        reader = csv.DictReader(formulas_file, delimiter=";")
        if reader.fieldnames is None:
            raise ValueError(f"Formula CSV has no header: {path}")
        missing = set(REQUIRED_COLUMNS) - set(reader.fieldnames)
        if missing:
            raise ValueError(
                f"Formula CSV is missing required column(s): {', '.join(sorted(missing))}"
            )
        formulas = list(reader)

    if not formulas:
        raise ValueError(f"Formula CSV contains no validations: {path}")
    results = []
    for line_number, formula in enumerate(formulas, start=2):
        validation_id = (formula.get("VALIDATION_ID") or "").strip()
        expression = (formula.get("EXPRESSION") or "").strip()
        if not validation_id or not expression:
            raise ValueError(
                f"Formula CSV line {line_number} requires VALIDATION_ID and EXPRESSION"
            )
        results.append(run_validation(spark, validation_id, expression))
    return results


def _argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Execute formula validations from a semicolon-delimited CSV."
    )
    parser.add_argument("formulas_csv", type=Path, help="CSV file containing formulas.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the validation job and return non-zero if any rows fail."""
    args = _argument_parser().parse_args(argv)
    spark = SparkSession.builder.appName("validation").getOrCreate()
    try:
        results = run_formulas(spark, args.formulas_csv)
        for result in results:
            print(
                f"{result.validation_id}: {result.failed_rows} failing rows "
                f"of {result.total_rows}"
            )
        return int(any(result.failed_rows for result in results))
    finally:
        spark.stop()


def submit(argv: Sequence[str] | None = None) -> int:
    """Launch this application through Spark's ``spark-submit`` command."""
    spark_submit = shutil.which("spark-submit")
    if spark_submit is None:
        raise FileNotFoundError(
            "spark-submit was not found; install Spark and ensure it is on PATH"
        )
    arguments = sys.argv[1:] if argv is None else argv
    result = subprocess.run(
        [spark_submit, str(Path(__file__).resolve()), *arguments],
        check=True,
    )
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
