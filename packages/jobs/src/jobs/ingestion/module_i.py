"""Parse and ingest CRG Module I fixed-width files."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

from datamodel.files.crg.module_i import (
    MODULE_I_DETAIL_RECORD_TYPES,
    MODULE_I_FIELDS,
    MODULE_I_HEADER_RECORD_TYPE,
    MODULE_I_TRAILER_RECORD_TYPE,
)
from datamodel.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from jobs.catalog.catalog_management import SparkCatalog
from jobs.validations.engine.validation import load_formulas, split_record_level

_RECORD_LEVEL_FORMULAS = (
    Path(__file__).parents[1] / "validations" / "formulas" / "record-level.csv"
)
_SOURCE_LINE_COLUMN = "__original_source_line"
_RECORD_TYPES = (
    MODULE_I_HEADER_RECORD_TYPE,
    *MODULE_I_DETAIL_RECORD_TYPES,
    MODULE_I_TRAILER_RECORD_TYPE,
)
_HEADER_FIELDS = {
    field.field_name: field
    for field in MODULE_I_FIELDS
    if field.record_type == MODULE_I_HEADER_RECORD_TYPE
}


def ingest_module_i(
    source: str,
    *,
    rejected_root: str | None = None,
    namespace: str = "raw",
    mode: str = "append",
    spark: SparkSession | None = None,
    catalog: SparkCatalog | None = None,
) -> dict[str, int]:
    """Read a Module I text file and write its detail records to Iceberg.

    The DI000 header supplies ``codigo_entidad`` and ``proceso`` for detail
    tables. The ZI990 trailer is validated but is not ingested as a table.
    """
    if mode not in {"append", "overwrite", "create"}:
        raise ValueError(f"Unsupported write mode: {mode}")

    destination = catalog or SparkCatalog(spark)
    lines = destination.spark.read.text(_spark_read_path(source)).select(
        F.col("value")
    )
    _validate_lines(lines)
    header_fields = {
        field.field_name: field for field in MODULE_I_FIELDS
        if field.record_type == MODULE_I_HEADER_RECORD_TYPE
    }
    header_rows = (
        lines.where(F.substring("value", 1, 5) == MODULE_I_HEADER_RECORD_TYPE)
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
        raise ValueError("Module I file must contain exactly one DI000 header")
    header = {name: header_rows[0][name] for name in _HEADER_FIELDS}
    if not header["codigo_entidad"]:
        raise ValueError("DI000 header must contain codigo_entidad")

    trailer_count = lines.where(
        F.substring("value", 1, 5) == MODULE_I_TRAILER_RECORD_TYPE
    ).count()
    if trailer_count != 1:
        raise ValueError("Module I file must contain exactly one ZI990 trailer")

    formulas = load_formulas(_RECORD_LEVEL_FORMULAS)
    counts: dict[str, int] = {}
    rejected = []
    for record_type in MODULE_I_DETAIL_RECORD_TYPES:
        frame = _parse_record(lines, record_type, header=header)
        frame, failed = split_record_level(frame, record_type, formulas)
        rejected.append(failed.select(_SOURCE_LINE_COLUMN))
        counts[record_type] = frame.count()
        if counts[record_type]:
            destination.write(
                record_type,
                namespace,
                frame.drop(_SOURCE_LINE_COLUMN),
                mode=mode,
            )

    rejected_lines = rejected[0]
    for failed in rejected[1:]:
        rejected_lines = rejected_lines.unionByName(failed)
    (
        rejected_lines.select(
            F.concat(F.col(_SOURCE_LINE_COLUMN), F.lit("R")).alias("value")
        )
        .write.mode("overwrite")
        .text(_rejection_path(source, rejected_root))
    )

    return counts


def _validate_lines(lines: DataFrame) -> None:
    """Reject malformed or unrecognized records rather than silently dropping them."""
    record_type = F.substring("value", 1, 5)
    malformed = lines.where(
        (F.length("value") != 500) | ~record_type.isin(*_RECORD_TYPES)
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
    header: Mapping[str, object] | None = None,
) -> DataFrame:
    """Parse one detail record type and order columns by its table definition."""
    fields = {
        field.field_name: field
        for field in MODULE_I_FIELDS
        if field.record_type == record_type
    }
    frame = lines.where(F.substring("value", 1, 5) == record_type)
    expressions = {
        name: _field_expression(field)
        for name, field in fields.items()
    }

    if record_type in MODULE_I_DETAIL_RECORD_TYPES:
        if header is None:
            raise ValueError("A DI000 header is required to parse detail records")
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

    definition = get_table_definition(record_type)
    return frame.select(
        F.col("value").alias(_SOURCE_LINE_COLUMN),
        *(expressions[column.name].alias(column.name) for column in definition.columns),
    )


def _rejection_path(source: str, rejected_root: str | None = None) -> str:
    """Resolve the rejected output path while preserving the input path.

    By default, replace ``staging/input/`` with ``staging/output/``. An
    explicit ``rejected_root`` instead receives the path relative to
    ``staging/input/`` (or just the source filename for other paths).
    """
    source_path = _spark_read_path(source).rstrip("/")
    marker = "/staging/input/"
    if marker in source_path:
        relative_path = source_path.split(marker, maxsplit=1)[1]
        if rejected_root is None:
            return source_path.replace(marker, "/staging/output/", 1)
    elif rejected_root is None:
        raise ValueError(
            "Cannot infer rejected output path: source must include "
            "'/staging/input/' or --rejected-root must be provided"
        )
    else:
        relative_path = source_path.rsplit("/", maxsplit=1)[-1]
    return f"{_spark_read_path(rejected_root).rstrip('/')}/{relative_path}"


def _field_expression(field):
    value = F.trim(F.substring("value", field.start_position, field.length))
    if field.field_format.startswith("9"):
        target_type = T.LongType() if field.length >= 10 else T.IntegerType()
        return value.cast(target_type)
    return value


__all__ = ("ingest_module_i",)
