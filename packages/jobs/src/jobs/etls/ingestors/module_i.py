"""Parse and ingest CRG Module I fixed-width files."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

from datamodel.modules.registry import ModuleDefinition
from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from jobs.catalog.catalog_management import SparkCatalog
from jobs.validations.engine.validation import load_formulas, split_record_level

_RECORD_LEVEL_FORMULAS = (
    Path(__file__).parents[2] / "validations" / "formulas" / "record-level.csv"
)
_SOURCE_LINE_COLUMN = "__original_source_line"


def ingest_module_i(
    source: str,
    module_definition: ModuleDefinition,
    *,
    namespace: str = "raw",
    mode: str = "append",
    spark: SparkSession | None = None,
    catalog: SparkCatalog | None = None,
) -> dict[str, int]:
    """Read a Module I text file and write its detail records to Iceberg.

    The DI000 header supplies ``codigo_entidad`` and ``proceso`` for detail
    tables. The ZI990 trailer is validated but is not ingested as a table.
    Rejected source lines are copied to staging/temp, not diagnostic tables.
    """
    if mode not in {"append", "overwrite", "create"}:
        raise ValueError(f"Unsupported write mode: {mode}")

    destination = catalog or SparkCatalog(spark)
    lines = destination.spark.read.text(_spark_read_path(source)).select(F.col("value"))
    _validate_lines(lines, module_definition)
    header_fields = {
        field.field_name: field
        for field in module_definition.fields
        if field.record_type == module_definition.header_record_type
    }
    header_rows = (
        lines.where(F.substring("value", 1, 5) == module_definition.header_record_type)
        .select(
            *(
                _field_expression(field).alias(name)
                for name, field in header_fields.items()
            )
        )
        .limit(2)
        .collect()
    )
    if len(header_rows) != 1:
        raise ValueError(
            f"Module I file must contain exactly one "
            f"{module_definition.header_record_type} header"
        )
    header = {name: header_rows[0][name] for name in header_fields}
    if not header["codigo_entidad"]:
        raise ValueError(
            f"{module_definition.header_record_type} header must contain codigo_entidad"
        )

    trailer_count = lines.where(
        F.substring("value", 1, 5) == module_definition.trailer_record_type
    ).count()
    if trailer_count != 1:
        raise ValueError(
            f"Module I file must contain exactly one "
            f"{module_definition.trailer_record_type} trailer"
        )

    formulas = load_formulas(_RECORD_LEVEL_FORMULAS)
    counts: dict[str, int] = {}
    invalid_records = []
    for record_type in module_definition.detail_record_types:
        frame = _parse_record(
            lines, record_type, module_definition=module_definition, header=header
        )
        frame, failed = split_record_level(frame, record_type, formulas)
        invalid_records.append(failed.select(_SOURCE_LINE_COLUMN))
        counts[record_type] = frame.count()
        if counts[record_type]:
            destination.write(
                record_type.lower(),
                namespace,
                frame.drop(_SOURCE_LINE_COLUMN),
                mode=mode,
            )

    invalid_lines = invalid_records[0]
    for failed in invalid_records[1:]:
        invalid_lines = invalid_lines.unionByName(failed)
    (
        invalid_lines.select(F.col(_SOURCE_LINE_COLUMN).alias("value"))
        .write.mode("overwrite")
        .text(_record_level_validation_path(source))
    )

    return counts


def _validate_lines(lines: DataFrame, module_definition: ModuleDefinition) -> None:
    """Reject malformed or unrecognized records rather than silently dropping them."""
    record_type = F.substring("value", 1, 5)
    malformed = lines.where(
        (F.length("value") != 500) | ~record_type.isin(*module_definition.record_order)
    )
    if malformed.limit(1).count():
        raise ValueError("Module I records must be recognized 500-character lines")


def _spark_read_path(source: str) -> str:
    """Use Hadoop's S3A scheme for S3 input paths."""
    if source.startswith("s3://"):
        return f"s3a://{source[len('s3://') :]}"
    return source


def _parse_record(
    lines: DataFrame,
    record_type: str,
    *,
    module_definition: ModuleDefinition,
    header: Mapping[str, object] | None = None,
) -> DataFrame:
    """Parse one detail record type and order columns by its table definition."""
    fields = {
        field.field_name: field
        for field in module_definition.fields
        if field.record_type == record_type
    }
    frame = lines.where(F.substring("value", 1, 5) == record_type)
    expressions = {name: _field_expression(field) for name, field in fields.items()}

    if record_type in module_definition.detail_record_types:
        if header is None:
            raise ValueError(
                f"A {module_definition.header_record_type} header is required "
                "to parse detail records"
            )
        expressions.update(
            {
                "codigo_entidad": F.lit(header["codigo_entidad"]),
                "proceso": F.lit(header["proceso"]).cast(T.IntegerType()),
                "fecha_referencia": F.lit(header["fecha_referencia"]).cast(
                    T.IntegerType()
                ),
                "numero_referencia": F.lit(header["numero_referencia"]).cast(
                    T.IntegerType()
                ),
                "nombre_entidad": F.lit(header["nombre_entidad"]),
            }
        )

    definition = get_table_definition(record_type.lower())
    return frame.select(
        F.col("value").alias(_SOURCE_LINE_COLUMN),
        *(expressions[column.name].alias(column.name) for column in definition.columns),
    )


def _record_level_validation_path(source: str) -> str:
    """Resolve the per-entity/module text dataset for rejected source lines."""
    source_path = _spark_read_path(source).rstrip("/")
    marker = "/staging/input/"
    if marker not in source_path:
        raise ValueError(
            "Cannot infer record-level validation path: source must include "
            "'/staging/input/'"
        )
    prefix, relative_path = source_path.split(marker, 1)
    parts = relative_path.split("/")
    if (
        len(parts) < 5
        or parts[0] != "entidad"
        or not parts[1]
        or parts[2] != "modulo"
        or not parts[3]
    ):
        raise ValueError(
            "Cannot infer record-level validation path: source must follow "
            "'/staging/input/entidad/<entity>/modulo/<module>/'"
        )
    entity_id, module_id = parts[1], parts[3]
    return (
        f"{prefix}/staging/temp/entity/{entity_id}/module/{module_id}"
        "/record-level-validations"
    )


def _field_expression(field):
    value = F.trim(F.substring("value", field.start_position, field.length))
    if field.field_format.startswith("9"):
        target_type = T.LongType() if field.length >= 10 else T.IntegerType()
        return value.cast(target_type)
    return value


__all__ = ("ingest_module_i",)
