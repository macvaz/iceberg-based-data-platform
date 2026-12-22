"""Execute formula CSV validations with Spark."""

from __future__ import annotations

import argparse
import csv
from collections.abc import Sequence
from dataclasses import dataclass
from functools import reduce
from operator import and_, or_
from pathlib import Path

from datamodel.tables.registry import list_table_definitions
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
from jobs.validations.engine.parser import (
    ColumnReference,
    ParsedExpression,
    parse_expression,
)

SPARK_CATALOG = "iceberg_catalog"
REQUIRED_COLUMNS = ("VALIDATION_ID", "EXPRESSION")


@dataclass(frozen=True)
class _FormulaRule:
    validation_id: str
    expression: str
    relation_id: str | None = None


@dataclass(frozen=True)
class _Relation:
    relation_id: str
    expression: ParsedExpression
    owner_alias: str
    attribution: str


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


def _compile(
    node: object,
    column_names: dict[tuple[str, str], str] | None = None,
) -> Column | object:
    """Compile the parser's allowlisted expression tree to Spark Columns."""
    if isinstance(node, ColumnReference):
        attribute = node.attribute
        if column_names is not None:
            source_name = node.alias if node.alias is not None else node.table
            attribute = column_names.get((source_name, node.attribute), attribute)
        return col(_quote_identifier(attribute))
    if isinstance(node, Tree):
        name = str(node.data)
        children = [child for child in node.children if not isinstance(child, Token)]
        tokens = [child for child in node.children if isinstance(child, Token)]

        if name == "start":
            return _compile(children[0], column_names)
        if name in {"string", "number", "true", "false", "null"}:
            return _literal(node)
        if name in {"or_expr", "and_expr"}:
            left, right = map(
                _as_column,
                (
                    _compile(children[0], column_names),
                    _compile(children[1], column_names),
                ),
            )
            return left | right if name == "or_expr" else left & right
        if name == "not_expr":
            return ~_as_column(_compile(children[0], column_names))
        if name == "comparison":
            left, right = map(
                _as_column,
                (
                    _compile(children[0], column_names),
                    _compile(children[1], column_names),
                ),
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
            value = _as_column(_compile(children[0], column_names))
            return value.isNull() if name == "is_null" else value.isNotNull()
        if name in {"in_list", "not_in_list"}:
            value = _as_column(_compile(children[0], column_names))
            values = [_compile(child, column_names) for child in children[1:]]
            result = value.isin(values)
            return ~result if name == "not_in_list" else result
        if name in {"between", "not_between"}:
            value, lower, upper = map(
                _as_column,
                (_compile(child, column_names) for child in children),
            )
            result = value.between(lower, upper)
            return ~result if name == "not_between" else result
        if name in {"like", "not_like"}:
            value = _as_column(_compile(children[0], column_names))
            pattern = _literal(Tree("string", [tokens[-1]]))
            result = value.like(str(pattern))
            return ~result if name == "not_like" else result
        if name == "rlike":
            value = _as_column(_compile(children[0], column_names))
            pattern = _literal(Tree("string", [tokens[-1]]))
            return value.rlike(str(pattern))
        raise ValueError(f"Unsupported expression node: {name}")
    return node


def _expression_column(expression: str) -> tuple[ParsedExpression, Column]:
    """Return a parsed rule and its compiled Spark predicate."""
    parsed = parse_expression(expression)
    references = list(
        parsed.scan_values(lambda value: isinstance(value, ColumnReference))
    )
    tables = {(ref.schema, ref.table) for ref in references}
    if not tables and not parsed.bindings:
        raise ValueError("A validation expression must reference a table")
    if parsed.bindings:
        if len(set(parsed.bindings)) != len(parsed.bindings):
            raise ValueError("A validation cannot bind the same table alias twice")
        if any(table not in tables for _, table in parsed.bindings) and len(
            parsed.bindings
        ) > 1:
            raise ValueError("Every joined table must be referenced by the rule")
    return parsed, _as_column(_compile(parsed.expression))


def run_validation(
    spark: SparkSession, validation_id: str, expression: str
) -> DataFrame:
    """Return the holder/fproceso rows that violate one rule."""
    return _run_rules(spark, [(validation_id, expression)])


def load_formulas(formulas_csv: str | Path) -> list[tuple[str, str]]:
    """Read formulas as ID/expression pairs for record-level callers."""
    return [
        (rule.validation_id, rule.expression)
        for rule in _load_formula_rules(formulas_csv)
    ]


def _load_formula_rules(formulas_csv: str | Path) -> list[_FormulaRule]:
    """Read formulas, including optional relation references."""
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
        relation_id = (formula.get("RELATION_ID") or "").strip() or None
        formulas.append(_FormulaRule(validation_id, expression, relation_id))
    return formulas


def _load_relations() -> dict[str, _Relation]:
    """Build named joins from the relationships declared on table definitions."""
    relations: dict[str, _Relation] = {}
    for source in list_table_definitions():
        for relationship in source.relationships:
            relation_id = relationship.id
            if relation_id in relations:
                raise ValueError(f"Duplicate relation ID: {relation_id}")

            source_alias = source.name.lower()
            bindings = [f"{source_alias} AS T({source.name})"]
            joins = []
            for target in relationship.targets:
                target_alias = target.table.lower()
                bindings.append(f"{target_alias} AS T({target.table})")
                conditions = " AND ".join(
                    f"{source_alias}.{source_field} = "
                    f"{target_alias}.{target_field}"
                    for field in target.join_fields
                    for source_field, target_field in (
                        ((field, field),) if isinstance(field, str) else (field,)
                    )
                )
                joins.append(
                    f"{target.join_type.upper()} JOIN {target_alias} ON {conditions}"
                )

            # Relationship metadata remains declarative; this DSL is assembled
            # only at runtime to reuse the validation parser/compiler.
            expression = (
                f"WITH {', '.join(bindings)} "
                f"{' '.join(joins)} CHECK TRUE"
            )
            parsed = parse_expression(expression)
            relations[relation_id] = _Relation(
                relation_id, parsed, source_alias, relationship.attribution
            )
    if not relations:
        raise ValueError("Table definitions contain no relationships")
    return relations


def split_record_level(
    dataframe: DataFrame,
    record_type: str,
    formulas: Sequence[tuple[str, str]],
) -> tuple[DataFrame, DataFrame]:
    """Split parsed records into those passing/failing their record-level rules."""
    predicates = []
    for _, expression in formulas:
        parsed, predicate = _expression_column(expression)
        references = list(
            parsed.scan_values(lambda value: isinstance(value, ColumnReference))
        )
        table = (
            parsed.bindings[0][1][1]
            if parsed.bindings
            else references[0].table
        )
        if table == record_type:
            if len(parsed.bindings) > 1:
                raise ValueError(
                    "Record-level validations cannot join multiple source tables"
                )
            predicates.append(_as_column(predicate))

    if not predicates:
        return dataframe, dataframe.limit(0)

    passes = reduce(
        and_, (coalesce(predicate, lit(False)) for predicate in predicates)
    )
    return dataframe.where(passes), dataframe.where(~passes)


def _run_rules(
    spark: SparkSession,
    formulas: Sequence[tuple[str, str] | _FormulaRule],
    relations: dict[str, _Relation] | None = None,
) -> DataFrame:
    """Evaluate rules together, sharing one table scan per source table."""
    rules_by_table: dict[tuple[str, str], list[tuple[str, Column]]] = {}
    joined_rules = []
    relation_rules: list[tuple[str, str, str]] = []
    for formula in formulas:
        if isinstance(formula, _FormulaRule):
            validation_id, expression, relation_id = (
                formula.validation_id,
                formula.expression,
                formula.relation_id,
            )
        else:
            validation_id, expression = formula
            relation_id = None
        if relation_id is not None:
            if relations is None or relation_id not in relations:
                raise ValueError(f"Unknown relation ID: {relation_id}")
            relation_rules.append((validation_id, expression, relation_id))
            continue
        parsed, predicate = _expression_column(expression)
        if len(parsed.bindings) > 1:
            joined_rules.append((validation_id, parsed))
            continue
        references = list(
            parsed.scan_values(lambda value: isinstance(value, ColumnReference))
        )
        if parsed.bindings:
            schema, table = parsed.bindings[0][1]
        else:
            schema, table = references[0].schema, references[0].table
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
                    (
                        col(_quote_identifier("codigo_entidad"))
                        if "codigo_entidad" in dataframe.columns
                        else lit(None).cast("string")
                    )
                    .cast("string")
                    .alias("entidad"),
                    (
                        col(_quote_identifier("codigo_operacion"))
                        if "codigo_operacion" in dataframe.columns
                        else lit(None).cast("string")
                    )
                    .cast("string")
                    .alias("codigo_operacion"),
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
                    col("codigo_entidad").cast("string").alias("entidad"),
                    col("codigo_operacion"),
                    col("codigo_titular"),
                    col("validaciones_incumplidas"),
                )
            )

    for validation_id, parsed in joined_rules:
        column_names: dict[tuple[str, str], str] = {}
        sources = {}
        next_column = 0
        for alias, (schema, table) in parsed.bindings:
            source = spark.table(_table_identifier(schema, table))
            selections = []
            for source_column in source.columns:
                internal_name = f"_validation_column_{next_column}"
                next_column += 1
                column_names[(alias, source_column)] = internal_name
                selections.append(
                    col(_quote_identifier(source_column)).alias(internal_name)
                )
            sources[alias] = source.select(*selections)

        first_alias = parsed.bindings[0][0]
        joined = sources[first_alias]
        for join in parsed.joins:
            joined = joined.join(
                sources[join.alias],
                _as_column(_compile(join.condition, column_names)),
                how=join.kind,
            )

        owner_alias, (owner_schema, owner_table) = parsed.bindings[0]
        owner_source = spark.table(_table_identifier(owner_schema, owner_table))
        process_column = "fproceso" if "fproceso" in owner_source.columns else "proceso"
        holder_column = (
            "codigo_titular"
            if "codigo_titular" in owner_source.columns
            else "codigo_titular_riesgo"
        )
        missing_columns = [
            column
            for column in (process_column, holder_column)
            if column not in owner_source.columns
        ]
        if missing_columns:
            raise ValueError(
                f"Validation source {owner_schema}.{owner_table} must contain "
                f"{', '.join(repr(column) for column in missing_columns)} "
                "to identify the reporting period and holder"
            )
        predicate = _as_column(_compile(parsed.expression, column_names))
        failures.append(
            joined.where(~coalesce(predicate, lit(False))).select(
                col(_quote_identifier(column_names[(owner_alias, process_column)]))
                .cast("int")
                .alias("fproceso"),
                (
                    col(_quote_identifier(column_names[(owner_alias, "codigo_entidad")]))
                    if "codigo_entidad" in owner_source.columns
                    else lit(None).cast("string")
                )
                .cast("string")
                .alias("entidad"),
                (
                    col(
                        _quote_identifier(
                            column_names[(owner_alias, "codigo_operacion")]
                        )
                    )
                    if "codigo_operacion" in owner_source.columns
                    else lit(None).cast("string")
                )
                .cast("string")
                .alias("codigo_operacion"),
                col(_quote_identifier(column_names[(owner_alias, holder_column)]))
                .alias("codigo_titular"),
                array(lit(validation_id)).alias("validaciones_incumplidas"),
            )
        )

    relation_frames: dict[
        str, tuple[DataFrame, dict[tuple[str, str], str], _Relation, dict[str, str]]
    ] = {}
    for validation_id, expression, relation_id in relation_rules:
        relation = relations[relation_id]
        if relation_id not in relation_frames:
            relation_frames[relation_id] = _build_relation_frame(spark, relation)
        joined, column_names, relation, owner_columns = relation_frames[relation_id]
        parsed = parse_expression(expression)
        references = list(
            parsed.scan_values(lambda value: isinstance(value, ColumnReference))
        )
        for reference in references:
            if (reference.table, reference.attribute) not in column_names:
                raise ValueError(
                    f"Relation {relation_id} does not provide "
                    f"{reference.schema}.{reference.table}.{reference.attribute}"
                )
        predicate = _as_column(_compile(parsed.expression, column_names))
        violation = ~coalesce(predicate, lit(False))
        owner_process = owner_columns.get("fproceso") or owner_columns.get("proceso")
        if owner_process is None:
            raise ValueError(
                f"Relation {relation_id} owner must contain 'fproceso' or 'proceso'"
            )
        owner_source = next(
            table
            for alias, table in relation.expression.bindings
            if alias == relation.owner_alias
        )
        process_column = (
            "fproceso"
            if owner_process == "fproceso"
            else "proceso"
        )
        if relation.attribution == "holder":
            holder = owner_columns.get("codigo_titular") or owner_columns.get(
                "codigo_titular_riesgo"
            )
            if holder is None:
                raise ValueError(
                    f"Relation {relation_id} owner must contain a holder column"
                )
            result_holder = col(_quote_identifier(holder))
        else:
            entity = owner_columns.get("codigo_entidad")
            operation = owner_columns.get("codigo_operacion")
            if entity is None or operation is None:
                raise ValueError(
                    f"Relation {relation_id} owner must contain "
                    "'codigo_entidad' and 'codigo_operacion'"
                )
            result_holder = lit(None).cast("string")
        failures.append(
            joined.where(violation).select(
                col(_quote_identifier(owner_process))
                .cast("int")
                .alias("fproceso"),
                (
                    col(_quote_identifier(owner_columns["codigo_entidad"]))
                    if "codigo_entidad" in owner_columns
                    else lit(None).cast("string")
                )
                .cast("string")
                .alias("entidad"),
                (
                    col(_quote_identifier(owner_columns["codigo_operacion"]))
                    if "codigo_operacion" in owner_columns
                    else lit(None).cast("string")
                )
                .cast("string")
                .alias("codigo_operacion"),
                result_holder.alias("codigo_titular"),
                array(lit(validation_id)).alias("validaciones_incumplidas"),
            )
        )

    if not failures:
        raise ValueError("A validation batch must contain at least one rule")
    combined = failures[0]
    for failure_frame in failures[1:]:
        combined = combined.unionByName(failure_frame)

    return combined.groupBy(
        "fproceso", "entidad", "codigo_operacion", "codigo_titular"
    ).agg(
        array_distinct(flatten(collect_list("validaciones_incumplidas"))).alias(
            "validaciones_incumplidas"
        )
    )


def _build_relation_frame(
    spark: SparkSession, relation: _Relation
) -> tuple[DataFrame, dict[tuple[str, str], str], _Relation, dict[str, str]]:
    """Build one joined relation and resolve its columns to internal names."""
    column_names: dict[tuple[str, str], str] = {}
    sources: dict[str, DataFrame] = {}
    owner_columns: dict[str, str] = {}
    next_column = 0
    for alias, (schema, table) in relation.expression.bindings:
        source = spark.table(_table_identifier(schema, table))
        selections = []
        for source_column in source.columns:
            internal_name = f"_relation_column_{next_column}"
            next_column += 1
            column_names[(alias, source_column)] = internal_name
            column_names[(table, source_column)] = internal_name
            if alias == relation.owner_alias:
                owner_columns[source_column] = internal_name
            selections.append(
                col(_quote_identifier(source_column)).alias(internal_name)
            )
        sources[alias] = source.select(*selections)

    first_alias = relation.expression.bindings[0][0]
    joined = sources[first_alias]
    for join in relation.expression.joins:
        joined = joined.join(
            sources[join.alias],
            _as_column(_compile(join.condition, column_names)),
            how=join.kind,
        )
    return joined, column_names, relation, owner_columns


def run_formulas(spark: SparkSession, formulas_csv: str | Path) -> None:
    """Run a formula batch and replace the modeled validation results table."""
    formulas_path = Path(formulas_csv)
    formulas = _load_formula_rules(formulas_path)
    relations = None
    if any(formula.relation_id for formula in formulas):
        relations = _load_relations()
    store_results(spark, _run_rules(spark, formulas, relations))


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
