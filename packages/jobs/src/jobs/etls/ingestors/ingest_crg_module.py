"""Ingestion for fixed-width CRG module records prepared as Parquet."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

from commons.datamodel.definitions import FileField, TableDefinition
from datamodel.modules.registry import ModuleDefinition
from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.catalog.catalog_management import SparkCatalog
from jobs.catalog.spark_session import create_spark_connect_session
from jobs.validations.engine.formulas import load_formulas
from jobs.validations.engine.record_level import split_record_level

_DECLARATION_KEYS = ("presentadora", "modulo", "fecha_envio", "envio")
_FORMULAS_PATH = (
    Path(__file__).resolve().parents[2] / "validations" / "formulas" / "record-level.csv"
)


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
    """Parse module records, attach header fields, validate, and write raw rows."""
    del file_date  # Prepared declaration paths are already date-scoped.
    paths = [source] if isinstance(source, str) else list(source)
    if not paths:
        raise ValueError("At least one declarations Parquet source is required")

    spark = spark or create_spark_connect_session(app_name="crg-module-ingestion")
    catalog = catalog or SparkCatalog(spark)
    declarations = spark.read.parquet(*(_spark_read_path(path) for path in paths))

    required = {*_DECLARATION_KEYS, "orden_linea", "tipo_registro", "registro"}
    missing = required.difference(declarations.columns)
    if missing:
        raise ValueError(
            "Declarations Parquet is missing required columns: "
            + ", ".join(sorted(missing))
        )

    header_fields = tuple(
        field
        for field in module_definition.fields
        if field.record_type == module_definition.header_record_type
        and field.field_name != "tipo_registro"
    )
    headers = _parse_records(
        declarations.where(
            F.col("tipo_registro") == module_definition.header_record_type
        ),
        header_fields,
    )

    formulas = load_formulas(_FORMULAS_PATH)
    counts: dict[str, int] = {}
    for record_type in module_definition.detail_record_types:
        table_name = module_definition.raw_tables[record_type]
        table_definition = get_table_definition(table_name)
        detail_fields = tuple(
            field
            for field in module_definition.fields
            if field.record_type == record_type and field.field_name != "tipo_registro"
        )
        table_columns = {column.name for column in table_definition.columns}
        detail_column_names = {field.field_name for field in detail_fields}
        header_column_names = tuple(
            dict.fromkeys(
                field.field_name
                for field in header_fields
                if field.field_name in table_columns
                and field.field_name not in detail_column_names
                and field.field_name not in _DECLARATION_KEYS
            )
        )

        parsed = _parse_records(
            declarations.where(F.col("tipo_registro") == record_type),
            detail_fields,
        )
        selected_headers = headers.select(
            *_DECLARATION_KEYS, *header_column_names
        )
        with_header = parsed.join(
            selected_headers, on=list(_DECLARATION_KEYS), how="left"
        )
        valid, _invalid = split_record_level(with_header, record_type, formulas)
        output = _cast_to_table_schema(valid, table_definition)
        counts[record_type] = output.count()
        catalog.write(table_name, namespace, output, mode=mode)
    return counts


def _parse_records(dataframe: DataFrame, fields: Sequence[FileField]) -> DataFrame:
    """Extract fields from the fixed-width record remainder after its type."""
    expressions = [F.col(key) for key in _DECLARATION_KEYS]
    expressions.append(F.col("tipo_registro"))
    for field in fields:
        # FileField positions are one-based in the whole record; `registro`
        # begins immediately after the five-character record type.
        raw = F.trim(
            F.substring(
                F.col("registro"),
                field.start_position - 5,
                field.length,
            )
        )
        value = F.when(raw == "", F.lit(None)).otherwise(raw)
        if field.fixed_value is not None:
            value = F.coalesce(value, F.lit(field.fixed_value))
        elif field.field_name.startswith("reservado"):
            value = F.coalesce(value, F.lit(" " * field.length))
        if field.field_format.startswith("9("):
            value = value.cast("long")
        expressions.append(value.alias(field.field_name))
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
