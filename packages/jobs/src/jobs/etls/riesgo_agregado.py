"""Build and merge the holder-level aggregated risk table."""

from __future__ import annotations

from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp
from pyspark.sql.functions import sum as spark_sum

from jobs.catalog.catalog_management import SPARK_CATALOG, SparkCatalog
from jobs.etls.merge import merge_dataframe


def build_riesgo_agregado_dataframe(
    detailed: DataFrame,
) -> DataFrame:
    """Sum validated detailed risk by holder, period, and exposed dimensions."""
    definition = get_table_definition("riesgo_agregado")
    risk_columns = [
        column.name
        for column in definition.columns
        if column.name.startswith("riesgo_")
    ]
    dimensions = [
        column.name
        for column in definition.columns
        if column.name not in {*risk_columns, "fecha_hora"}
    ]
    aggregated = detailed.groupBy(*dimensions).agg(
        *(spark_sum(name).alias(name) for name in risk_columns)
    )

    return aggregated.withColumn("fecha_hora", current_timestamp()).select(
        *(column.name for column in definition.columns)
    )


def _table_identifier(namespace: str, table_name: str) -> str:
    """Return a quoted identifier for a table in the configured Spark catalog."""
    quoted_namespace = ".".join(
        f"`{part.replace('`', '``')}`" for part in namespace.split(".")
    )
    return f"`{SPARK_CATALOG}`.{quoted_namespace}.`{table_name.replace('`', '``')}`"


def aggregate_risk(
    source_namespace: str = "exposed",
    target_namespace: str = "exposed",
    spark: SparkSession | None = None,
) -> DataFrame:
    """Build and merge ``riesgo_agregado`` from validated ``riesgo_detallado``."""
    session = spark or SparkCatalog().spark
    dataframe = build_riesgo_agregado_dataframe(
        session.table(_table_identifier(source_namespace, "riesgo_detallado")),
    )
    definition = get_table_definition("riesgo_agregado")
    # Aggregation is a complete projection of detailed risk. Remove target groups
    # that disappeared when consolidation rejected their last valid operation.
    previous_keys = session.table(
        _table_identifier(target_namespace, "riesgo_agregado")
    ).select(*definition.business_key)
    return merge_dataframe(
        dataframe,
        definition,
        target_namespace,
        replace_keys=previous_keys,
    )
