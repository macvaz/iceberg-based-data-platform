"""Ingestion for fixed-width GTR module records prepared as Parquet."""

from __future__ import annotations

from collections.abc import Sequence

from commons.datamodel.definitions import FileField, TableDefinition
from datamodel.modules.registry import ModuleDefinition
from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.catalog.catalog_management import SparkCatalog
from jobs.catalog.spark_session import create_spark_connect_session
from jobs.validations.engine.gtr_record_level import full_record, split_gtr_record_level

_DECLARATION_KEYS = ("presentadora", "modulo", "fecha_envio", "envio")
_RECORD_TYPE_LENGTH = 2


def ingest_module(
    source: str | Sequence[str],
    module_definition: ModuleDefinition,
    *,
    namespace: str = "raw",
    mode: str = "append",
    spark: SparkSession | None = None,
    catalog: SparkCatalog | None = None,
    file_date: str | None = None,
) -> dict[str, int]:
    """Validate and parse GTR details, without module-level/L2/L3 filtering."""
    del file_date  # Prepared declaration paths are already date-scoped.
    paths = [source] if isinstance(source, str) else list(source)
    if not paths:
        raise ValueError("At least one declarations Parquet source is required")

    spark = spark or create_spark_connect_session(app_name="gtr-module-ingestion")
    catalog = catalog or SparkCatalog(spark)
    declarations = spark.read.parquet(*(_spark_read_path(path) for path in paths))

    required = {
        *_DECLARATION_KEYS,
        "orden_linea",
        "tipo_registro",
        "referencia_envio",
        "entidad_declarante",
        "registro",
    }
    missing = required.difference(declarations.columns)
    if missing:
        raise ValueError(
            "Declarations Parquet is missing required columns: "
            + ", ".join(sorted(missing))
        )

    counts: dict[str, int] = {}
    for record_type in module_definition.detail_record_types:
        table_name = module_definition.raw_tables[record_type]
        table_definition = get_table_definition(table_name)
        detail_fields = tuple(
            field
            for field in module_definition.fields
            if field.record_type == record_type
        )
        valid, _invalid = split_gtr_record_level(
            declarations.where(
                F.substring(F.col("tipo_registro"), 1, _RECORD_TYPE_LENGTH)
                == record_type
            ),
            detail_fields,
            record_type,
        )
        parsed = _parse_records(valid, detail_fields, record_type)
        output = _cast_to_table_schema(parsed, table_definition)
        counts[record_type] = output.count()
        catalog.write(table_name, namespace, output, mode=mode)
    return counts


def _parse_records(
    dataframe: DataFrame,
    fields: Sequence[FileField],
    record_type: str,
) -> DataFrame:
    """Extract fields by position from the reassembled fixed-width record."""
    record = full_record()
    expressions = [F.col(key) for key in _DECLARATION_KEYS] + [
        F.lit(record_type).alias("tipo_registro")
    ]
    for field in fields:
        if field.field_name == "tipo_registro":
            continue
        raw = F.trim(F.substring(record, field.start_position, field.length))
        value = F.when(raw == "", F.lit(None)).otherwise(raw)
        if field.fixed_value is not None:
            value = F.coalesce(value, F.lit(field.fixed_value))
        if field.field_format.startswith("9("):
            value = value.cast("long")
        output_name = (
            "fproceso" if field.field_name == "fecha_proceso" else field.field_name
        )
        expressions.append(value.alias(output_name))
    return dataframe.select(*expressions)


def _cast_to_table_schema(
    dataframe: DataFrame, table_definition: TableDefinition
) -> DataFrame:
    """Select table columns and coerce parsed values to their declared types."""
    expressions = []
    for column in table_definition.columns:
        if column.dtype.kind == "string":
            spark_type = "string"
        elif column.dtype.kind == "integer":
            assert column.dtype.bit_width is not None
            spark_type = {
                8: "tinyint",
                16: "smallint",
                32: "int",
                64: "bigint",
            }[column.dtype.bit_width]
        elif column.dtype.kind == "floating":
            assert column.dtype.bit_width is not None
            spark_type = "float" if column.dtype.bit_width == 32 else "double"
        else:
            spark_type = column.dtype.kind
        expressions.append(F.col(column.name).cast(spark_type).alias(column.name))
    return dataframe.select(*expressions)


def _spark_read_path(path: str) -> str:
    """Use Hadoop's S3A scheme for S3 Parquet sources."""
    return f"s3a://{path[len('s3://') :]}" if path.startswith("s3://") else path


__all__ = ("ingest_module",)
