"""Consolidate operation/holder risk, excluding operations with validation failures."""

from __future__ import annotations

from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.catalog.catalog_management import SparkCatalog
from jobs.etls.merge import merge_dataframe
from jobs.etls.riesgo_agregado import _table_identifier
from jobs.validations.engine.persistence import group_failures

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


def build_riesgo_detallado_dataframe(
    di001: DataFrame,
    di002: DataFrame,
    di003: DataFrame,
    validations: DataFrame,
) -> DataFrame:
    """Return valid operation/holder risk; diagnostic rows are persisted separately."""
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
        .withColumn("validaciones_incumplidas", F.array().cast("array<string>"))
        .select(
            *(
                column.name
                for column in get_table_definition("riesgo_detallado").columns
            )
        )
    )


def consolidate_risk(
    source_namespace: str = "raw",
    target_namespace: str = "exposed",
    spark: SparkSession | None = None,
) -> DataFrame:
    """Merge valid detailed risk and amount-free diagnostics for rejected operations."""
    session = spark or SparkCatalog().spark
    di001, di002, di003 = (
        session.table(_table_identifier(source_namespace, name))
        for name in ("DI001", "DI002", "DI003")
    )
    # Read the diagnostics mirrored by validation batches, which replace
    # modeled.resultado_validaciones. Ingestion rejections live only in staging/output.
    diagnostics = session.table(
        _table_identifier(target_namespace, "riesgo_detallado")
    ).select(*_OPERATION_KEY, "codigo_titular", "validaciones_incumplidas")
    failures = group_failures(diagnostics.where(F.size("validaciones_incumplidas") > 0))
    valid = build_riesgo_detallado_dataframe(di001, di002, di003, failures)
    operation_failures = group_failures(
        failures.withColumn("codigo_titular", F.lit(None).cast("string"))
    ).drop("codigo_titular")
    holders = (
        _holder_risk(di002, di003).select(*_OPERATION_KEY, "codigo_titular").distinct()
    )
    rejected = group_failures(
        failures.unionByName(holders.join(operation_failures, _OPERATION_KEY, "inner"))
    )
    # Replacing the complete failed business-key groups removes any stale amounts
    # from an earlier, successful consolidation without losing their diagnostics.
    rejected = rejected.select(
        *(
            F.col(field.name)
            if field.name in rejected.columns
            else F.current_timestamp().alias(field.name)
            if field.name == "fecha_hora"
            else F.lit(None).cast(field.dataType).alias(field.name)
            for field in valid.schema
        )
    )
    return merge_dataframe(
        valid.unionByName(rejected),
        get_table_definition("riesgo_detallado"),
        target_namespace,
    )
