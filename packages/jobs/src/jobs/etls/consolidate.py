"""Consolidate operation/holder risk and persist module-level validations."""

from __future__ import annotations

import os
from pathlib import Path

from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.catalog.catalog_management import SPARK_CATALOG, SparkCatalog
from jobs.date_utils import validate_file_date
from jobs.etls.commons.merge import merge_dataframe
from jobs.staging import application_staging_directory
from jobs.validations.engine.validation import (
    run_formulas,
)

_OPERATION_KEY = ["fproceso", "entidad", "codigo_operacion"]
_MODULE_VALIDATION_FORMULAS = (
    Path(__file__).parents[1] / "validations" / "formulas" / "module-level.csv"
)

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


def _table_identifier(namespace: str, table_name: str) -> str:
    """Return a quoted identifier for a table in the configured Spark catalog."""
    quoted_namespace = ".".join(
        f"`{part.replace('`', '``')}`" for part in namespace.split(".")
    )
    return f"`{SPARK_CATALOG}`.{quoted_namespace}.`{table_name.replace('`', '``')}`"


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
) -> DataFrame:
    """Build operation/holder risk rows before module-validation filtering."""
    operations = di001.select(
        F.col("proceso").cast("int").alias("fproceso"),
        F.col("codigo_entidad").alias("entidad"),
        "codigo_operacion",
        *(
            F.col(column).alias(target)
            for target, source, column in _DIMENSIONS
            if source == "operation" and target != "fproceso"
        ),
    )
    joined = operations.join(_holder_risk(di002, di003), _OPERATION_KEY, "left")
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
        .agg(
            *(
                F.sum(F.coalesce(F.col(target), F.lit(0).cast("long"))).alias(target)
                for target, _, _ in _RISK_COLUMNS
            )
        )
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


def _load_module_validation_failures(
    spark: SparkSession, file_date: str, application: str = "crg"
) -> DataFrame:
    """Read module-validation failures for the requested processing date."""
    validate_file_date(file_date)
    bucket = os.getenv("ICEBERG_CATALOG_BUCKET", "lakehouse")
    app_directory, module_directory = application_staging_directory(application)
    return spark.read.parquet(
        f"s3a://{bucket}/staging/temp/{file_date}/"
        f"{app_directory}/{module_directory}/"
        "validaciones_modulos.parquet"
    )


def consolidate_risk(
    file_date: str,
    source_namespace: str = "raw",
    target_namespace: str = "exposed",
    spark: SparkSession | None = None,
    application: str = "crg",
) -> DataFrame:
    """Validate, filter failing operations, then replace their complete key groups."""
    validate_file_date(file_date)
    session = spark or SparkCatalog().spark
    di001, di002, di003 = (
        session.table(_table_identifier(source_namespace, name))
        for name in ("di001", "di002", "di003")
    )
    run_formulas(
        session, _MODULE_VALIDATION_FORMULAS, file_date, application=application
    )
    consolidated = build_operaciones_titular_dataframe(di001, di002, di003)
    failed_operation_keys = (
        _load_module_validation_failures(session, file_date, application)
        .select(*_OPERATION_KEY)
        .distinct()
    )
    consolidated = consolidated.join(
        failed_operation_keys, _OPERATION_KEY, "left_anti"
    )
    # Replace complete evaluated operations so earlier amounts do not survive.
    operation_keys = di001.select(
        F.col("proceso").cast("int").alias("fproceso"),
        F.col("codigo_entidad").alias("entidad"),
        "codigo_operacion",
    )
    for source in (di002, di003):
        operation_keys = operation_keys.unionByName(
            source.select(
                F.col("proceso").cast("int").alias("fproceso"),
                F.col("codigo_entidad").alias("entidad"),
                "codigo_operacion",
            )
        )
    return merge_dataframe(
        consolidated,
        get_table_definition("operaciones_titular"),
        target_namespace,
        replace_keys=operation_keys.distinct(),
    )
