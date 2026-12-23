"""Persist diagnostic rows without replacing existing detailed-risk dimensions."""

from uuid import uuid4

from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from jobs.validations.engine.catalog import _quote_identifier, _table_identifier

VALIDATION_KEY = ("fproceso", "entidad", "codigo_operacion", "codigo_titular")


def group_failures(results: DataFrame) -> DataFrame:
    """Collect the current run's distinct IDs for each validation business key."""
    return results.groupBy(*VALIDATION_KEY).agg(
        F.sort_array(
            F.array_distinct(F.flatten(F.collect_list("validaciones_incumplidas")))
        ).alias("validaciones_incumplidas")
    )


def store_detailed_failures(results: DataFrame) -> None:
    """Replace validation IDs per key, retaining any existing dimensional rows."""
    _merge_outcomes(results, "exposed", "riesgo_detallado")


def _merge_outcomes(results: DataFrame, namespace: str, table: str) -> None:
    staged = group_failures(results).localCheckpoint(eager=True)
    source_view = f"__validation_failures_{uuid4().hex}"
    spark = results.sparkSession
    try:
        staged.createOrReplaceTempView(source_view)
        key = " AND ".join(
            f"target.{_quote_identifier(name)} <=> source.{_quote_identifier(name)}"
            for name in VALIDATION_KEY
        )
        columns = [column.name for column in get_table_definition(table).columns]
        values = [
            f"source.{_quote_identifier(name)}"
            if name in (*VALIDATION_KEY, "validaciones_incumplidas")
            else "current_timestamp()"
            if name == "fecha_hora"
            else "NULL"
            for name in columns
        ]
        spark.sql(
            f"MERGE INTO {_table_identifier(namespace, table)} AS target "
            f"USING {_quote_identifier(source_view)} AS source ON {key} "
            "WHEN MATCHED THEN UPDATE SET "
            "target.validaciones_incumplidas = source.validaciones_incumplidas "
            "WHEN NOT MATCHED AND size(source.validaciones_incumplidas) > 0 THEN INSERT "
            f"({', '.join(_quote_identifier(name) for name in columns)}) "
            f"VALUES ({', '.join(values)})"
        ).collect()
    finally:
        spark.catalog.dropTempView(source_view)
        staged.unpersist()
