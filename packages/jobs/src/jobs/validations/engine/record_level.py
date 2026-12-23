"""Apply record-scoped validation predicates to parsed records."""

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from jobs.validations.engine.expressions import (
    _as_column,
    _expression_column,
)
from jobs.validations.engine.parser import ColumnReference


def split_record_level(
    dataframe: DataFrame,
    record_type: str,
    formulas: Sequence[tuple[str, str]],
) -> tuple[DataFrame, DataFrame]:
    """Split parsed records into those passing/failing their record-level rules."""
    violations = []
    for validation_id, expression in formulas:
        parsed, predicate = _expression_column(expression)
        references = list(
            parsed.scan_values(lambda value: isinstance(value, ColumnReference))
        )
        table = parsed.bindings[0][1][1] if parsed.bindings else references[0].table
        if table == record_type.lower():
            if len(parsed.bindings) > 1:
                raise ValueError(
                    "Record-level validations cannot join multiple source tables"
                )
            violations.append(
                F.when(
                    ~F.coalesce(_as_column(predicate), F.lit(False)),
                    F.lit(validation_id),
                )
            )

    validation_ids = (
        F.array_distinct(
            F.filter(F.array(*violations), lambda value: value.isNotNull())
        )
        if violations
        else F.array().cast("array<string>")
    )
    checked = dataframe.withColumn("validaciones_incumplidas", validation_ids)
    return (
        checked.where(F.size("validaciones_incumplidas") == 0).drop(
            "validaciones_incumplidas"
        ),
        checked.where(F.size("validaciones_incumplidas") > 0),
    )
