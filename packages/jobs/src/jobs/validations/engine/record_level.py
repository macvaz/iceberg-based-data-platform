"""Apply record-scoped validation predicates to parsed records."""

from collections.abc import Sequence
from functools import reduce
from operator import and_

from pyspark.sql import DataFrame
from pyspark.sql.functions import coalesce, lit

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
    predicates = []
    for _, expression in formulas:
        parsed, predicate = _expression_column(expression)
        references = list(
            parsed.scan_values(lambda value: isinstance(value, ColumnReference))
        )
        table = parsed.bindings[0][1][1] if parsed.bindings else references[0].table
        if table == record_type:
            if len(parsed.bindings) > 1:
                raise ValueError(
                    "Record-level validations cannot join multiple source tables"
                )
            predicates.append(_as_column(predicate))

    if not predicates:
        return dataframe, dataframe.limit(0)

    passes = reduce(and_, (coalesce(predicate, lit(False)) for predicate in predicates))
    return dataframe.where(passes), dataframe.where(~passes)
