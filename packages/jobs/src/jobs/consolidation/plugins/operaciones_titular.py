"""Build validated operation/holder risk for the operaciones_titular datamart."""

from __future__ import annotations

import os
from pathlib import Path

from datamodel.modules.registry import ModuleDefinition
from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.consolidation.contracts import (
    ConsolidationContext,
    ConsolidationResult,
)
from jobs.date_utils import validate_file_date
from jobs.staging import module_staging_directory
from jobs.validations.engine.validation import run_formulas

_OPERATION_KEY = ["fproceso", "entidad", "codigo_operacion"]
_MODULE_VALIDATION_FORMULAS = (
    Path(__file__).parents[2] / "validations" / "formulas" / "module-level.csv"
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
    spark: SparkSession, file_date: str, module: ModuleDefinition
) -> DataFrame:
    """Read module-validation failures for the requested processing date."""
    validate_file_date(file_date)
    bucket = os.getenv("ICEBERG_CATALOG_BUCKET", "lakehouse")
    app_directory, module_directory = module_staging_directory(module)
    return spark.read.parquet(
        f"s3a://{bucket}/staging/temp/{file_date}/"
        f"{app_directory}/{module_directory}/"
        "validaciones_modulos.parquet"
    )


class OperacionesTitularPlugin:
    """Validate Module I's operation/holder risk and identify replacement groups."""

    required_record_types: tuple[str, ...] = ("DI001", "DI002", "DI003")

    def build(self, context: ConsolidationContext) -> ConsolidationResult:
        di001, di002, di003 = (
            context.source(record_type) for record_type in self.required_record_types
        )
        run_formulas(
            context.spark,
            _MODULE_VALIDATION_FORMULAS,
            context.file_date,
            application=context.module.application,
            module=context.module,
            module_id="I",
            source_overrides={
                ("raw", "di001"): di001,
                ("raw", "di002"): di002,
                ("raw", "di003"): di003,
            },
        )
        consolidated = build_operaciones_titular_dataframe(di001, di002, di003)
        failed_operation_keys = (
            _load_module_validation_failures(
                context.spark, context.file_date, context.module
            )
            .select(*_OPERATION_KEY)
            .distinct()
        )
        consolidated = consolidated.join(
            failed_operation_keys, _OPERATION_KEY, "left_anti"
        )
        # Include rejected and orphaned operations to remove stale rows on reruns.
        keys = [
            source.select(
                F.col("proceso").cast("int").alias("fproceso"),
                F.col("codigo_entidad").alias("entidad"),
                "codigo_operacion",
            )
            for source in (di001, di002, di003)
        ]
        operation_keys = keys[0].unionByName(keys[1]).unionByName(keys[2]).distinct()
        return ConsolidationResult(rows=consolidated, replace_keys=operation_keys)
