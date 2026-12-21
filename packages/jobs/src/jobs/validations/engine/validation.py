"""Execute formula CSV validations with Spark."""

from __future__ import annotations

import argparse
import csv
from collections.abc import Sequence
from functools import reduce
from operator import or_
from pathlib import Path

from lark import Token, Tree
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.column import Column
from pyspark.sql.functions import (
    array,
    array_distinct,
    coalesce,
    col,
    collect_list,
    concat,
    flatten,
    lit,
    when,
)
from pyspark.sql.functions import filter as array_filter

from jobs.catalog.spark_session import (
    create_spark_connect_session as _create_spark_connect_session,
)
from jobs.validations.engine.parser import ColumnReference, parse_expression

SPARK_CATALOG = "iceberg_catalog"
REQUIRED_COLUMNS = ("VALIDATION_ID", "EXPRESSION")


def create_spark_session() -> SparkSession:
    """Connect to the Spark server that owns the ``iceberg_catalog`` catalog."""
    return _create_spark_connect_session(app_name="Running validations")


def _quote_identifier(identifier: str) -> str:
    return f"`{identifier.replace('`', '``')}`"


def _table_identifier(schema: str, table: str) -> str:
    namespace = ".".join(_quote_identifier(part) for part in schema.split("."))
    return f"{_quote_identifier(SPARK_CATALOG)}.{namespace}.{_quote_identifier(table)}"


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
            left, right = map(
                _as_column, (_compile(children[0]), _compile(children[1]))
            )
            return left | right if name == "or_expr" else left & right
        if name == "not_expr":
            return ~_as_column(_compile(children[0]))
        if name == "comparison":
            left, right = map(
                _as_column, (_compile(children[0]), _compile(children[1]))
            )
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
            pattern = _literal(Tree("string", [tokens[-1]]))
            result = value.like(str(pattern))
            return ~result if name == "not_like" else result
        if name == "rlike":
            value = _as_column(_compile(children[0]))
            pattern = _literal(Tree("string", [tokens[-1]]))
            return value.rlike(str(pattern))
        raise ValueError(f"Unsupported expression node: {name}")
    return node


def _expression_column(expression: str) -> tuple[str, str, Column]:
    """Return the source table and Spark predicate for a single-table rule."""
    tree = parse_expression(expression)
    references = list(
        tree.scan_values(lambda value: isinstance(value, ColumnReference))
    )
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
) -> DataFrame:
    """Return the holder/fproceso rows that violate one rule."""
    return _run_rules(spark, [(validation_id, expression)])


def _run_rules(spark: SparkSession, formulas: Sequence[tuple[str, str]]) -> DataFrame:
    """Evaluate rules together, sharing one table scan per source table."""
    rules_by_table: dict[tuple[str, str], list[tuple[str, Column]]] = {}
    for validation_id, expression in formulas:
        schema, table, predicate = _expression_column(expression)
        rules_by_table.setdefault((schema, table), []).append(
            (validation_id, _as_column(predicate))
        )

    failures = []
    for (schema, table), rules in rules_by_table.items():
        dataframe = spark.table(_table_identifier(schema, table))
        process_column = (
            "fproceso" if "fproceso" in dataframe.columns else "proceso"
        )
        holder_column = (
            "codigo_titular"
            if "codigo_titular" in dataframe.columns
            else "codigo_titular_riesgo"
        )
        violation_conditions = [
            ~coalesce(predicate, lit(False)) for _, predicate in rules
        ]
        any_violation = reduce(or_, violation_conditions)
        violation_arrays = [
            array(
                when(
                    violation,
                    lit(validation_id),
                )
            )
            for (validation_id, _), violation in zip(
                rules, violation_conditions, strict=True
            )
        ]
        violated_validations = array_filter(
            concat(*violation_arrays),
            lambda validation_id: validation_id.isNotNull(),
        )

        if holder_column in dataframe.columns:
            for column in (process_column, holder_column):
                if column not in dataframe.columns:
                    raise ValueError(
                        f"Validation source {schema}.{table} must contain "
                        f"'{column}' to identify the reporting period and holder"
                    )
            failures.append(
                dataframe.where(any_violation).select(
                    col(_quote_identifier(process_column))
                    .cast("int")
                    .alias("fproceso"),
                    col(_quote_identifier(holder_column)).alias("codigo_titular"),
                    violated_validations.alias("validaciones_incumplidas"),
                )
            )
            continue

        if table != "DI001":
            raise ValueError(
                f"Validation source {schema}.{table} must contain "
                f"'{holder_column}' to identify the holder"
            )

        operation_source_columns = (
            "codigo_entidad",
            process_column,
            "codigo_operacion",
        )
        for column in operation_source_columns:
            if column not in dataframe.columns:
                raise ValueError(
                    f"Validation source {schema}.{table} must contain "
                    f"'{column}' to attribute operation-level failures to holders"
                )
        join_columns = ("codigo_entidad", "proceso", "codigo_operacion")
        operation_failures = dataframe.where(any_violation).select(
            *[
                col(_quote_identifier(source_column)).alias(target_column)
                for source_column, target_column in zip(
                    operation_source_columns, join_columns, strict=True
                )
            ],
            col(_quote_identifier(process_column)).cast("int").alias("fproceso"),
            violated_validations.alias("validaciones_incumplidas"),
        )
        for holder_table in ("DI002", "DI003"):
            holder_dataframe = spark.table(
                _table_identifier(schema, holder_table)
            )
            holder_column = "codigo_titular_riesgo"
            holder_process_column = (
                "fproceso"
                if "fproceso" in holder_dataframe.columns
                else "proceso"
            )
            holder_join_columns = (
                "codigo_entidad",
                holder_process_column,
                "codigo_operacion",
            )
            missing_columns = [
                column
                for column in (*holder_join_columns, holder_column)
                if column not in holder_dataframe.columns
            ]
            if missing_columns:
                raise ValueError(
                    f"Validation source {schema}.{holder_table} must contain "
                    f"{', '.join(repr(column) for column in missing_columns)} "
                    "to attribute DI001 failures to holders"
                )
            holder_keys = holder_dataframe.select(
                *[
                    col(_quote_identifier(source_column)).alias(target_column)
                    for source_column, target_column in zip(
                        holder_join_columns, join_columns, strict=True
                    )
                ],
                col(_quote_identifier(holder_column)).alias("codigo_titular"),
            )
            failures.append(
                operation_failures.join(
                    holder_keys, on=list(join_columns), how="inner"
                )
                .select(
                    col("fproceso"),
                    col("codigo_titular"),
                    col("validaciones_incumplidas"),
                )
            )

    combined = failures[0]
    for failure_frame in failures[1:]:
        combined = combined.unionByName(failure_frame)

    return combined.groupBy("fproceso", "codigo_titular").agg(
        array_distinct(flatten(collect_list("validaciones_incumplidas"))).alias(
            "validaciones_incumplidas"
        )
    )


def run_formulas(spark: SparkSession, formulas_csv: str | Path) -> None:
    """Run a formula batch and replace the modeled validation results table."""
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
        formula_rows = list(reader)

    if not formula_rows:
        raise ValueError(f"Formula CSV contains no validations: {path}")
    formulas = []
    for line_number, formula in enumerate(formula_rows, start=2):
        validation_id = (formula.get("VALIDATION_ID") or "").strip()
        expression = (formula.get("EXPRESSION") or "").strip()
        if not validation_id or not expression:
            raise ValueError(
                f"Formula CSV line {line_number} requires VALIDATION_ID and EXPRESSION"
            )
        formulas.append((validation_id, expression))
    store_results(spark, _run_rules(spark, formulas))


def store_results(spark: SparkSession, results: DataFrame) -> None:
    """Replace the modeled validation results with this run's violations."""
    results.writeTo(_table_identifier("modeled", "resultado_validaciones")).overwrite(
        lit(True)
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
