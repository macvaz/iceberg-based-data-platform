"""Extract declared fields from source files into a Parquet dataset."""

from __future__ import annotations

import os
import re
from datetime import datetime
from urllib.parse import urlsplit, urlunsplit

from datamodel.files import FileDefinition, get_file_definition
from datamodel.modules.registry import ModuleDefinition, list_module_definitions
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from jobs.catalog.spark_session import create_spark_connect_session
from jobs.staging import application_staging_directory

_DECLARATION_NAME = "declaraciones.parquet"
_INVALID_DECLARATION_NAME = "declaraciones_invalidas.parquet"
_SOURCE_LINE_NUMBER = "__source_line_number"
_DECLARATION_FILE_KEY = ("presentadora", "modulo", "fecha_envio", "envio")


def prepare_declarations(
    source: str = "s3://lakehouse/staging/input/",
    *,
    module_definition: ModuleDefinition,
    file_date: str,
    output_path: str | None = None,
    spark: SparkSession | None = None,
) -> str:
    """Write raw declarations and identify files with unordered records."""
    application = module_definition.application.lower()
    application_staging_directory(application)
    definition = get_file_definition(application, _DECLARATION_NAME)
    if definition.file_pattern is None:
        raise ValueError(f"File definition {definition.name!r} has no file pattern")
    source_pattern = re.compile(definition.file_pattern)
    java_pattern = re.sub(r"\(\?P<[^>]+>", "(", definition.file_pattern)
    _validate_file_date(file_date)

    session = spark or create_spark_connect_session(app_name="prepare-declarations")
    lines = session.read.text(
        _spark_read_path(_source_for_date(source, file_date))
    ).select(F.col("value"), F.input_file_name().alias("__source_path"))
    lines = lines.filter(F.col("__source_path").rlike(java_pattern))
    date_capture = source_pattern.groupindex["date"]
    lines = lines.filter(
        F.regexp_extract("__source_path", java_pattern, date_capture) == file_date
    )
    module_capture = source_pattern.groupindex["module"]
    module_code = module_definition.name.rsplit("_", 1)[-1].upper()
    lines = lines.filter(
        F.upper(
            F.regexp_extract("__source_path", java_pattern, module_capture)
        )
        == module_code
    )
    if lines.limit(1).count() == 0:
        raise FileNotFoundError(
            f"No source files match module {module_code!r} for "
            f"{definition.name!r} under {source}"
        )
    lines = _add_source_line_numbers(lines)
    if output_path is None:
        output_path = _default_output_path(file_date, definition, module_definition)

    extracted = _extract_fields(lines, definition)
    extracted.write.mode("overwrite").parquet(output_path)
    write_invalid_declarations(output_path, spark=session)
    return output_path


def write_invalid_declarations(
    declarations_path: str,
    *,
    output_path: str | None = None,
    spark: SparkSession | None = None,
) -> str:
    """Write unordered entity/module pairs beside a declarations Parquet dataset."""
    destination = output_path or _sibling_output_path(
        declarations_path, _INVALID_DECLARATION_NAME
    )
    session = spark or create_spark_connect_session(
        app_name="invalid-declarations"
    )
    _write_invalid_declarations(session, declarations_path, destination)
    return destination


def _write_invalid_declarations(
    spark: SparkSession,
    declarations_path: str,
    output_path: str,
) -> None:
    """Write entity/module pairs for files violating their module record order."""
    declarations = spark.read.parquet(_spark_read_path(declarations_path))
    definitions = _module_definitions_by_code(list_module_definitions())

    rank_expression = None
    for code, definition in definitions.items():
        record_ranks = {
            record_type: rank for rank, record_type in enumerate(definition.record_order)
        }
        for record_type, rank in record_ranks.items():
            condition = (F.upper(F.col("modulo")) == code) & (
                F.substring(F.col("tipo_registro"), 1, len(record_type))
                == record_type
            )
            rank_expression = (
                F.when(condition, F.lit(rank))
                if rank_expression is None
                else rank_expression.when(condition, F.lit(rank))
            )
    if rank_expression is None:
        raise ValueError("No module record-order definitions are registered")

    ranked = declarations.withColumn("__record_order_rank", rank_expression)
    file_window = Window.partitionBy(*_DECLARATION_FILE_KEY).orderBy("orden_linea")
    ordered = ranked.withColumn(
        "__previous_record_order_rank",
        F.lag("__record_order_rank").over(file_window),
    )
    invalid = ordered.where(
        F.col("__record_order_rank").isNull()
        | (
            F.col("__previous_record_order_rank").isNotNull()
            & (
                F.col("__record_order_rank")
                < F.col("__previous_record_order_rank")
            )
        )
    )
    invalid.select(
        F.col("presentadora").alias("entity"),
        F.col("modulo").alias("module"),
    ).distinct().write.mode("overwrite").parquet(_spark_read_path(output_path))


def _module_definitions_by_code(
    definitions: tuple[ModuleDefinition, ...],
) -> dict[str, ModuleDefinition]:
    """Map module schema names (for example, ``module_i``) to file codes."""
    by_code: dict[str, ModuleDefinition] = {}
    for definition in definitions:
        code = definition.name.rsplit("_", 1)[-1].upper()
        if code in by_code:
            raise ValueError(f"Duplicate module record order for code {code!r}")
        by_code[code] = definition
    return by_code


def _extract_fields(lines: DataFrame, definition: FileDefinition) -> DataFrame:
    """Build a dataframe from each declaration's path or line extraction rule."""
    if definition.file_pattern is None:
        raise ValueError(f"File definition {definition.name!r} has no file pattern")
    java_pattern = re.sub(r"\(\?P<[^>]+>", "(", definition.file_pattern)
    expressions = []
    for field in definition.fields:
        if field.source == "path":
            assert field.capture is not None
            capture_index = re.compile(definition.file_pattern).groupindex[
                field.capture
            ]
            expression = F.regexp_extract(
                F.col("__source_path"), java_pattern, capture_index
            )
            if field.format == "YYYYMMDD":
                expression = F.to_date(expression, "yyyyMMdd")
            elif field.name == "modulo":
                expression = F.upper(expression)
        elif field.source == "line":
            assert field.start is not None and field.length is not None
            expression = F.substring("value", field.start, field.length)
        elif field.source == "line_number":
            expression = F.col(_SOURCE_LINE_NUMBER)
        else:
            raise ValueError(
                f"Unsupported source {field.source!r} in {definition.name!r}"
            )
        expressions.append(expression.alias(field.name))
    return lines.select(*expressions)


def _add_source_line_numbers(lines: DataFrame) -> DataFrame:
    """Assign each source row a one-based line number within its file."""
    indexed = lines.withColumn("__source_row_id", F.monotonically_increasing_id())
    return indexed.withColumn(
        _SOURCE_LINE_NUMBER,
        F.row_number().over(
            Window.partitionBy("__source_path").orderBy("__source_row_id")
        ),
    ).drop("__source_row_id")


def _spark_read_path(source: str) -> str:
    """Use Hadoop's S3A scheme for S3 input paths."""
    if source.startswith("s3://"):
        return f"s3a://{source[len('s3://') :]}"
    return source


def _source_for_date(source: str, file_date: str) -> str:
    """Narrow a source directory or prefix to the requested date folder."""
    if any(char in source for char in "*?[]"):
        return source

    source_prefix = source.rstrip("/")
    source_name = source_prefix.rsplit("/", 1)[-1]
    if source_name == file_date or os.path.splitext(source_name)[1]:
        return source
    return f"{source_prefix}/{file_date}"


def _default_output_path(
    file_date: str,
    definition: FileDefinition,
    module_definition: ModuleDefinition,
) -> str:
    """Return the date-partitioned S3 destination for extracted declarations."""
    bucket = os.getenv("ICEBERG_CATALOG_BUCKET", "lakehouse")
    app_directory, module_directory = application_staging_directory(
        module_definition.application
    )
    return (
        f"s3a://{bucket}/staging/temp/{file_date}/"
        f"{app_directory}/{module_directory}/{definition.name}"
    )


def _sibling_output_path(source_path: str, output_name: str) -> str:
    """Place an output beside a Parquet dataset or inside a destination directory."""
    parsed = urlsplit(source_path)
    path = parsed.path.rstrip("/")
    if path.rsplit("/", 1)[-1].endswith(".parquet"):
        parent = path.rpartition("/")[0]
    else:
        parent = path
    sibling_path = f"{parent}/{output_name}" if parent else output_name
    return urlunsplit((parsed.scheme, parsed.netloc, sibling_path, "", ""))


def _spark_read_path(path: str) -> str:
    """Use Hadoop's S3A scheme for S3 paths."""
    if path.startswith("s3://"):
        return f"s3a://{path[len('s3://') :]}"
    return path


def _validate_file_date(file_date: str) -> None:
    """Require a real calendar date represented exactly as YYYYMMDD."""
    try:
        parsed_date = datetime.strptime(file_date, "%Y%m%d")
    except ValueError as error:
        raise ValueError("file_date must be a valid date in YYYYMMDD format") from error
    if parsed_date.strftime("%Y%m%d") != file_date:
        raise ValueError("file_date must be a valid date in YYYYMMDD format")


__all__ = ("prepare_declarations", "write_invalid_declarations")
