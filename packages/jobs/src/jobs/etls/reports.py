"""Generate detailed or aggregated holder reports from exposed operation risk."""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.catalog.catalog_management import SPARK_CATALOG, SparkCatalog

_RISK_KEYS = (
    "tipo_producto",
    "naturaleza_intervencion",
    "relacion_solidaria_colectiva",
    "numero_participantes",
    "moneda",
    "plazo_residual",
    "tipo_garantia_real_principal",
    "cobertura_garantia_real",
    "tipo_garantia_personal_principal",
    "cobertura_garantia_personal",
    "situacion_operacion",
)
_AMOUNT_COLUMNS = (
    "riesgo_directo_dispuesto_total",
    "riesgo_directo_dispuesto_vencido",
    "riesgo_directo_intereses_demora_dispuesto",
    "riesgo_directo_no_dispuesto",
    "riesgo_indirecto_dispuesto_total",
    "riesgo_indirecto_dispuesto_vencido",
    "riesgo_indirecto_intereses_demora_dispuesto",
    "riesgo_indirecto_no_dispuesto",
)


def _table_identifier(namespace: str, table_name: str) -> str:
    """Return a quoted identifier for a table in the configured Spark catalog."""
    quoted_namespace = ".".join(
        f"`{part.replace('`', '``')}`" for part in namespace.split(".")
    )
    return f"`{SPARK_CATALOG}`.{quoted_namespace}.`{table_name.replace('`', '``')}`"


def build_report_dataframe(
    operations: DataFrame,
    fproceso: int,
    codigo_titular: str,
    report_type: str,
) -> DataFrame:
    """Filter holder-period records and optionally aggregate across operations."""
    if report_type not in {"detailed", "aggregated"}:
        raise ValueError("report_type must be 'detailed' or 'aggregated'")

    matching = operations.where(
        (F.col("fproceso") == fproceso) & (F.col("codigo_titular") == codigo_titular)
    )
    if report_type == "detailed":
        return matching

    return matching.groupBy(
        "fproceso", "codigo_titular", *_RISK_KEYS
    ).agg(*(F.sum(column).alias(column) for column in _AMOUNT_COLUMNS))


def report_output_path(
    fproceso: int,
    codigo_titular: str,
    report_type: str,
    bucket: str | None = None,
) -> str:
    """Build the canonical staged Parquet destination for a holder-period report."""
    if report_type not in {"detailed", "aggregated"}:
        raise ValueError("report_type must be 'detailed' or 'aggregated'")
    bucket = bucket or os.getenv("ICEBERG_CATALOG_BUCKET", "lakehouse")
    return (
        f"s3a://{bucket}/staging/reports/"
        f"{codigo_titular}-{fproceso}-{report_type}.report.parquet"
    )


def generate_report(
    fproceso: int,
    codigo_titular: str,
    report_type: str,
    *,
    namespace: str = "exposed",
    output_path: str | None = None,
    spark: SparkSession | None = None,
) -> str:
    """Write one detailed or aggregated report as Parquet and return its path."""
    session = spark or SparkCatalog().spark
    operations = session.table(_table_identifier(namespace, "operaciones_titular"))
    report = build_report_dataframe(
        operations, fproceso, codigo_titular, report_type
    )
    destination = output_path or report_output_path(
        fproceso, codigo_titular, report_type
    )
    report.write.mode("overwrite").parquet(destination)
    return destination
