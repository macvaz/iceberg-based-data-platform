"""Extract declared fields from source files into a Parquet dataset."""

from __future__ import annotations

import os
import re
from datetime import datetime
from urllib.parse import urlsplit, urlunsplit

from datamodel.files import FileDefinition, get_file_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from jobs.catalog.spark_session import create_spark_connect_session
from jobs.etls.declarations_valid import declarations_valid

_DECLARATION_NAME = "declaraciones.parquet"
_SOURCE_ROW_ID = "__source_row_id"


def declaration_check(
    source: str = "s3://lakehouse/staging/input/",
    *,
    file_date: str | None = None,
    output_path: str | None = None,
    spark: SparkSession | None = None,
) -> str:
    """Write raw declarations and their header-enriched valid records."""
    definition = get_file_definition(_DECLARATION_NAME)
    if definition.file_pattern is None:
        raise ValueError(f"File definition {definition.name!r} has no file pattern")
    source_pattern = re.compile(definition.file_pattern)
    java_pattern = re.sub(r"\(\?P<[^>]+>", "(", definition.file_pattern)
    if file_date is not None:
        _validate_file_date(file_date)

    session = spark or create_spark_connect_session(app_name="declaration-check")
    lines = session.read.text(
        _spark_read_path(_source_for_date(source, file_date))
    ).select(F.col("value"), F.input_file_name().alias("__source_path"))
    lines = lines.filter(F.col("__source_path").rlike(java_pattern))
    if file_date is not None:
        date_capture = source_pattern.groupindex["date"]
        lines = lines.filter(
            F.regexp_extract("__source_path", java_pattern, date_capture) == file_date
        )
    if lines.limit(1).count() == 0:
        raise FileNotFoundError(
            f"No source files match {definition.name!r} under {source}"
        )
    if output_path is None:
        if file_date is None:
            date_capture = source_pattern.groupindex["date"]
            matched_dates = (
                lines.select(
                    F.regexp_extract("__source_path", java_pattern, date_capture).alias(
                        "source_date"
                    )
                )
                .distinct()
                .limit(2)
                .collect()
            )
            if len(matched_dates) > 1:
                raise ValueError(
                    "Matching source files span multiple dates; pass --date or --output"
                )
            output_date = matched_dates[0]["source_date"]
        else:
            output_date = file_date
        output_path = _default_output_path(output_date, definition)

    lines = lines.withColumn(_SOURCE_ROW_ID, F.monotonically_increasing_id())
    extracted = _extract_fields(lines, definition)
    extracted.write.mode("overwrite").parquet(output_path)
    declarations_valid(
        output_path,
        output_path=_valid_output_path(output_path),
        spark=session,
    )
    return output_path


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
        elif field.source == "line_number":
            expression = F.row_number().over(
                Window.partitionBy("__source_path").orderBy(_SOURCE_ROW_ID)
            )
        else:
            assert field.start is not None and field.length is not None
            expression = F.substring("value", field.start, field.length)
        expressions.append(expression.alias(field.name))
    return lines.select(*expressions)


def _spark_read_path(source: str) -> str:
    """Use Hadoop's S3A scheme for S3 input paths."""
    if source.startswith("s3://"):
        return f"s3a://{source[len('s3://') :]}"
    return source


def _source_for_date(source: str, file_date: str | None) -> str:
    """Narrow a source directory or prefix to the requested date folder."""
    if file_date is None or any(char in source for char in "*?[]"):
        return source

    source_prefix = source.rstrip("/")
    source_name = source_prefix.rsplit("/", 1)[-1]
    if source_name == file_date or os.path.splitext(source_name)[1]:
        return source
    return f"{source_prefix}/{file_date}"


def _default_output_path(file_date: str, definition: FileDefinition) -> str:
    """Return the date-partitioned S3 destination for extracted declarations."""
    bucket = os.getenv("ICEBERG_CATALOG_BUCKET", "lakehouse")
    return f"s3a://{bucket}/staging/temp/{file_date}/{definition.name}"


def _valid_output_path(declarations_path: str) -> str:
    """Place the YAML-declared valid output beside raw declarations."""
    valid_name = get_file_definition("declarationes_validas.parquet").name
    parsed = urlsplit(declarations_path)
    path = parsed.path.rstrip("/")
    if path.rsplit("/", 1)[-1].endswith(".parquet"):
        parent = path.rpartition("/")[0]
    else:
        parent = path
    valid_path = (
        f"{parent}/{valid_name}"
        if parent
        else valid_name
    )
    return urlunsplit((parsed.scheme, parsed.netloc, valid_path, "", ""))


def _validate_file_date(file_date: str) -> None:
    """Require a real calendar date represented exactly as YYYYMMDD."""
    try:
        parsed_date = datetime.strptime(file_date, "%Y%m%d")
    except ValueError as error:
        raise ValueError("file_date must be a valid date in YYYYMMDD format") from error
    if parsed_date.strftime("%Y%m%d") != file_date:
        raise ValueError("file_date must be a valid date in YYYYMMDD format")


__all__ = ("declaration_check",)
