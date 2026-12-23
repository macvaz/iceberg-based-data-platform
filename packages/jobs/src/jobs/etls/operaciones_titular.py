"""Consolidate operation/holder risk, excluding operations with validation failures."""

from __future__ import annotations

import os

from datamodel.tables.registry import get_table_definition
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.catalog.catalog_management import SPARK_CATALOG, SparkCatalog
from jobs.etls.merge import merge_dataframe

_OPERATION_KEY = ["fproceso", "entidad", "codigo_operacion"]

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

_VALIDATIONS_SCHEMA = (
    "fproceso INT, entidad STRING, codigo_operacion STRING, "
    "codigo_titular STRING, validaciones_incumplidas ARRAY<STRING>"
)


def _table_identifier(namespace: str, table_name: str) -> str:
    """Return a quoted identifier for a table in the configured Spark catalog."""
    quoted_namespace = ".".join(
        f"`{part.replace('`', '``')}`" for part in namespace.split(".")
    )
    return f"`{SPARK_CATALOG}`.{quoted_namespace}.`{table_name.replace('`', '``')}`"


def _read_validations(spark: SparkSession, path: str) -> DataFrame:
    """Read staged validation failures, treating a never-created dataset as empty."""
    try:
        validations = spark.read.parquet(path)
        # Spark Connect can defer path/schema resolution until the DataFrame is used.
        _schema = validations.schema
        return validations
    except AnalysisException as error:
        if error.getCondition() != "PATH_NOT_FOUND":
            raise
        return spark.createDataFrame([], _VALIDATIONS_SCHEMA)


def _holder_risk(di002: DataFrame, di003: DataFrame) -> DataFrame:
    """Keep each risk amount with its own holder, avoiding cross-holder products."""
    frames = []
    for source_name, source in (("direct", di002), ("indirect", di003)):
        frames.append(
            source.select(
                F.col("proceso").cast("int").alias("fproceso"),
                F.col("codigo_entidad").alias("entidad"),
                "codigo_operacion",
                F.col("codigo_titular_riesgo").alias("codigo_titular"),
                F.col("tipo_intervencion").alias("naturaleza_intervencion"),
                *(
                    (
                        F.col(column)
                        if risk_source == source_name
                        else F.lit(0).cast("long")
                    ).alias(target)
                    for target, risk_source, column in _RISK_COLUMNS
                ),
            )
        )
    return frames[0].unionByName(frames[1])


def build_operaciones_titular_dataframe(
    di001: DataFrame,
    di002: DataFrame,
    di003: DataFrame,
    validations: DataFrame,
) -> DataFrame:
    """Return only risk for operations without modeled validation failures."""
    failures = validations.where(F.size("validaciones_incumplidas") > 0)
    invalid_operations = failures.select(*_OPERATION_KEY).distinct()
    operations = di001.select(
        F.col("proceso").cast("int").alias("fproceso"),
        F.col("codigo_entidad").alias("entidad"),
        "codigo_operacion",
        *(
            F.col(column).alias(target)
            for target, source, column in _DIMENSIONS
            if source == "operation" and target != "fproceso"
        ),
    ).join(invalid_operations, _OPERATION_KEY, "left_anti")
    joined = operations.join(_holder_risk(di002, di003), _OPERATION_KEY, "inner")
    dimensions = [
        *_OPERATION_KEY,
        "codigo_titular",
        *(
            target
            for target, _, _ in _DIMENSIONS
            if target not in {"fproceso", "codigo_titular"}
        ),
    ]
    return (
        joined.groupBy(*dimensions)
        .agg(*(F.sum(target).alias(target) for target, _, _ in _RISK_COLUMNS))
        .withColumn("fecha_hora", F.current_timestamp())
        .withColumn("relacion_solidaria_colectiva", F.lit(None).cast("string"))
        .withColumn("numero_participantes", F.lit(None).cast("int"))
        .select(
            *(
                column.name
                for column in get_table_definition("operaciones_titular").columns
            )
        )
    )


def consolidate_risk(
    source_namespace: str = "raw",
    target_namespace: str = "exposed",
    spark: SparkSession | None = None,
) -> DataFrame:
    """Merge valid risk, consulting the staged validation results dataset."""
    session = spark or SparkCatalog().spark
    di001, di002, di003 = (
        session.table(_table_identifier(source_namespace, name))
        for name in ("di001", "di002", "di003")
    )
    bucket = os.getenv("ICEBERG_CATALOG_BUCKET", "lakehouse")
    validations = _read_validations(
        session, f"s3a://{bucket}/staging/temp/module-level-validations"
    )
    valid = build_operaciones_titular_dataframe(di001, di002, di003, validations)
    # Replace complete evaluated operations, including those with no valid output.
    # Otherwise earlier amounts (or legacy diagnostics) would survive a rejection.
    operation_keys = validations.select(*_OPERATION_KEY)
    for source in (di001, di002, di003):
        operation_keys = operation_keys.unionByName(
            source.select(
                F.col("proceso").cast("int").alias("fproceso"),
                F.col("codigo_entidad").alias("entidad"),
                "codigo_operacion",
            )
        )
    return merge_dataframe(
        valid,
        get_table_definition("operaciones_titular"),
        target_namespace,
        replace_keys=operation_keys.distinct(),
    )
