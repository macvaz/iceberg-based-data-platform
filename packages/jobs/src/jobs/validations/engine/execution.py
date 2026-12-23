"""Evaluate rule batches against Spark tables and shape violation results."""

from collections.abc import Sequence
from functools import reduce
from operator import or_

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

from jobs.validations.engine.catalog import _quote_identifier, _table_identifier
from jobs.validations.engine.expressions import _as_column, _compile, _expression_column
from jobs.validations.engine.formulas import _FormulaRule, _Relation
from jobs.validations.engine.parser import ColumnReference, parse_expression


def _run_rules(
    spark: SparkSession,
    formulas: Sequence[tuple[str, str] | _FormulaRule],
    relations: dict[str, _Relation] | None = None,
    *,
    include_passes: bool = False,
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
        process_column = "fproceso" if "fproceso" in dataframe.columns else "proceso"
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
                dataframe.where(any_violation | lit(include_passes)).select(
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
        operation_failures = dataframe.where(
            any_violation | lit(include_passes)
        ).select(
            *[
                col(_quote_identifier(source_column)).alias(target_column)
                for source_column, target_column in zip(
                    operation_source_columns, join_columns, strict=True
                )
            ],
            col(_quote_identifier(process_column)).cast("int").alias("fproceso"),
            violated_validations.alias("validaciones_incumplidas"),
        )
        if include_passes:
            # Visit the operation diagnostic key too, so corrected records
            # can clear an earlier operation-grain rejection.
            failures.append(
                operation_failures.select(
                    "fproceso",
                    col("codigo_entidad").cast("string").alias("entidad"),
                    "codigo_operacion",
                    lit(None).cast("string").alias("codigo_titular"),
                    array().cast("array<string>").alias("validaciones_incumplidas"),
                )
            )
        for holder_table in ("DI002", "DI003"):
            holder_dataframe = spark.table(_table_identifier(schema, holder_table))
            holder_column = "codigo_titular_riesgo"
            holder_process_column = (
                "fproceso" if "fproceso" in holder_dataframe.columns else "proceso"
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
                ).select(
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
        violation = ~coalesce(predicate, lit(False))
        failures.append(
            joined.where(violation | lit(include_passes)).select(
                col(_quote_identifier(column_names[(owner_alias, process_column)]))
                .cast("int")
                .alias("fproceso"),
                (
                    col(
                        _quote_identifier(column_names[(owner_alias, "codigo_entidad")])
                    )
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
                col(
                    _quote_identifier(column_names[(owner_alias, holder_column)])
                ).alias("codigo_titular"),
                when(violation, array(lit(validation_id)))
                .otherwise(array().cast("array<string>"))
                .alias("validaciones_incumplidas"),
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
        process_column = "fproceso" if owner_process == "fproceso" else "proceso"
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
            joined.where(violation | lit(include_passes)).select(
                col(_quote_identifier(owner_process)).cast("int").alias("fproceso"),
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
                when(violation, array(lit(validation_id)))
                .otherwise(array().cast("array<string>"))
                .alias("validaciones_incumplidas"),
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
