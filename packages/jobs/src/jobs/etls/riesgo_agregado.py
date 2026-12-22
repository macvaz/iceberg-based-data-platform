"""Build and merge the holder-level aggregated risk table."""

from __future__ import annotations

from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp, lit
from pyspark.sql.functions import sum as spark_sum

from jobs.catalog.catalog_management import SPARK_CATALOG, SparkCatalog
from jobs.etls.merge import merge_dataframe

_RISK_COLUMNS = (
    ("riesgo_directo_dispuesto_total", "direct", "directo_dispuesto_total"),
    ("riesgo_directo_dispuesto_vencido", "direct", "directo_vencido"),
    (
        "riesgo_directo_intereses_demora_dispuesto",
        "direct",
        "directo_interes_mora",
    ),
    ("riesgo_directo_no_dispuesto", "direct", "directo_disponible"),
    ("riesgo_indirecto_dispuesto_total", "indirect", "indirecto_dispuesto_total"),
    ("riesgo_indirecto_dispuesto_vencido", "indirect", "indirecto_vencido"),
    (
        "riesgo_indirecto_intereses_demora_dispuesto",
        "indirect",
        "indirecto_interes_mora",
    ),
    ("riesgo_indirecto_no_dispuesto", "indirect", "indirecto_disponible"),
)

_DIMENSIONS = (
    ("fproceso", "operation", "proceso"),
    ("codigo_titular", "direct", "codigo_titular_riesgo"),
    ("tipo_producto", "operation", "tipo_producto"),
    ("naturaleza_intervencion", "direct", "tipo_intervencion"),
    ("moneda", "operation", "moneda"),
    ("plazo_residual", "operation", "plazo_residual"),
    ("tipo_garantia_real_principal", "operation", "tipo_garantia_real"),
    ("cobertura_garantia_real", "operation", "cobertura_garantia_real"),
    ("tipo_garantia_personal_principal", "operation", "tipo_garantia_personal"),
    ("cobertura_garantia_personal", "operation", "cobertura_garantia_personal"),
    ("situacion_operacion", "operation", "situacion_operacion"),
)


def build_riesgo_agregado_dataframe(
    di001: DataFrame,
    di002: DataFrame,
    di003: DataFrame,
) -> DataFrame:
    """Join each risk table to DI001 and aggregate risk by holder dimensions."""
    operation = di001.alias("operation")
    direct = di002.alias("direct")
    indirect = di003.alias("indirect")
    operation_keys = ("codigo_entidad", "proceso", "codigo_operacion")

    direct_join = [
        col(f"operation.{key}") == col(f"direct.{key}") for key in operation_keys
    ]
    indirect_join = [
        col(f"operation.{key}") == col(f"indirect.{key}") for key in operation_keys
    ]
    joined = operation.join(direct, direct_join, "inner").join(
        indirect, indirect_join, "inner"
    )

    dimension_expressions = [
        col(f"{source}.{column}").alias(target)
        for target, source, column in _DIMENSIONS
    ]
    risk_expressions = [
        spark_sum(col(f"{source}.{column}")).alias(target)
        for target, source, column in _RISK_COLUMNS
    ]
    aggregated = joined.groupBy(*dimension_expressions).agg(*risk_expressions)

    return (
        aggregated.withColumn("fecha_hora", current_timestamp())
        .withColumn("relacion_solidaria_colectiva", lit(None).cast("string"))
        .withColumn("numero_participantes", lit(None).cast("int"))
        .select(
            *(column.name for column in get_table_definition("riesgo_agregado").columns)
        )
    )


def _table_identifier(namespace: str, table_name: str) -> str:
    """Return a quoted identifier for a table in the configured Spark catalog."""
    quoted_namespace = ".".join(
        f"`{part.replace('`', '``')}`" for part in namespace.split(".")
    )
    return f"`{SPARK_CATALOG}`.{quoted_namespace}.`{table_name.replace('`', '``')}`"


def aggregate_risk(
    source_namespace: str = "raw",
    target_namespace: str = "exposed",
    spark: SparkSession | None = None,
) -> DataFrame:
    """Build and merge ``riesgo_agregado`` from DI001, DI002, and DI003."""
    session = spark or SparkCatalog().spark
    dataframe = build_riesgo_agregado_dataframe(
        session.table(_table_identifier(source_namespace, "DI001")),
        session.table(_table_identifier(source_namespace, "DI002")),
        session.table(_table_identifier(source_namespace, "DI003")),
    )
    return merge_dataframe(
        dataframe,
        get_table_definition("riesgo_agregado"),
        target_namespace,
    )
