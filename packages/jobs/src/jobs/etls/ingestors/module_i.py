"""Parse and ingest CRG Module I fixed-width files."""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

from datamodel.files import get_file_definition
from datamodel.modules.registry import ModuleDefinition
from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from jobs.catalog.catalog_management import SparkCatalog
from jobs.validations.engine.validation import load_formulas, split_record_level

_RECORD_LEVEL_FORMULAS = (
    Path(__file__).parents[2] / "validations" / "formulas" / "record-level.csv"
)
_SOURCE_LINE_COLUMN = "__original_source_line"
_SOURCE_LINE_NUMBER = "__source_line_number"
_DECLARATIONS_FILE = get_file_definition("declaraciones.parquet")


def ingest_module_i(
    source: str | Sequence[str],
    module_definition: ModuleDefinition,
    *,
    namespace: str = "raw",
    mode: str = "append",
    spark: SparkSession | None = None,
    catalog: SparkCatalog | None = None,
    file_date: str | None = None,
) -> dict[str, int]:
    """Read Module I text files together and write their detail records.

    Each file's DI000 header supplies metadata for that file's details. ZI990
    trailers are validated but not ingested. Rejected rows from all files are
    combined in one Parquet dataset under staging/temp.
    """
    if mode not in {"append", "overwrite", "create"}:
        raise ValueError(f"Unsupported write mode: {mode}")

    sources = [source] if isinstance(source, str) else list(source)
    if not sources:
        raise ValueError("At least one Module I source is required")
    if file_date is not None:
        _validate_file_date(file_date)

    destination = catalog or SparkCatalog(spark)
    lines = (
        destination.spark.read.option("recursiveFileLookup", "true").text(
            [_spark_read_path(path) for path in sources]
        )
        .select(F.col("value"), F.input_file_name().alias("__source_path"))
    )
    if file_date is not None:
        lines = lines.where(
            F.input_file_name().rlike(rf"/{re.escape(file_date)}/")
        )
    lines = _add_source_line_numbers(lines)
    source_paths = [
        row["__source_path"]
        for row in lines.select("__source_path").distinct().collect()
    ]
    if not source_paths:
        suffix = f" for date {file_date}" if file_date else ""
        raise FileNotFoundError(f"No input files found under: {sources[0]}{suffix}")

    _validate_lines(lines, module_definition)
    _validate_record_order(lines, module_definition)
    header_fields = {
        field.field_name: field
        for field in module_definition.fields
        if field.record_type == module_definition.header_record_type
    }
    headers = (
        lines.where(F.substring("value", 1, 5) == module_definition.header_record_type)
        .select(
            F.col("__source_path"),
            *(
                _field_expression(field).alias(name)
                for name, field in header_fields.items()
            )
        )
    )
    header_counts = {
        _canonical_source_path(row["__source_path"]): row["count"]
        for row in headers.groupBy("__source_path").count().collect()
    }
    canonical_source_paths = {_canonical_source_path(path) for path in source_paths}
    if any(header_counts.get(path, 0) != 1 for path in canonical_source_paths):
        raise ValueError(
            f"Each Module I file must contain exactly one "
            f"{module_definition.header_record_type} header"
        )
    if headers.where(F.col("codigo_entidad").isNull() | (F.col("codigo_entidad") == "")).limit(1).count():
        raise ValueError(
            f"{module_definition.header_record_type} header must contain codigo_entidad"
        )

    trailer_counts = {
        row["__source_path"]: row["count"]
        for row in lines.where(
            F.substring("value", 1, 5) == module_definition.trailer_record_type
        )
        .groupBy("__source_path")
        .count()
        .collect()
    }
    if any(trailer_counts.get(path, 0) != 1 for path in canonical_source_paths):
        raise ValueError(
            f"Each Module I file must contain exactly one "
            f"{module_definition.trailer_record_type} trailer"
        )

    formulas = load_formulas(_RECORD_LEVEL_FORMULAS)
    counts: dict[str, int] = {}
    invalid_records = []
    for record_type in module_definition.detail_record_types:
        frame = _parse_record(
            lines, record_type, module_definition=module_definition, headers=headers,
        )
        frame, failed = split_record_level(frame, record_type, formulas)
        invalid_records.append(
            failed.withColumn("record_type", F.lit(record_type))
        )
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
        invalid_lines = invalid_lines.unionByName(failed, allowMissingColumns=True)
    invalid_lines.write.mode("overwrite").parquet(
        _record_level_validation_path(source_paths)
    )

    return counts


def _validate_file_date(file_date: str) -> None:
    """Require the optional date filter to be a real YYYYMMDD calendar date."""
    try:
        parsed_date = datetime.strptime(file_date, "%Y%m%d")
    except (TypeError, ValueError) as error:
        raise ValueError("file_date must be a valid date in YYYYMMDD format") from error
    if parsed_date.strftime("%Y%m%d") != file_date:
        raise ValueError("file_date must be a valid date in YYYYMMDD format")


def _validate_lines(lines: DataFrame, module_definition: ModuleDefinition) -> None:
    """Reject malformed or unrecognized records rather than silently dropping them."""
    record_type = F.substring("value", 1, 5)
    malformed = lines.where(
        (F.length("value") != 500) | ~record_type.isin(*module_definition.record_order)
    )
    if malformed.limit(1).count():
        raise ValueError("Module I records must be recognized 500-character lines")


def _add_source_line_numbers(lines: DataFrame) -> DataFrame:
    """Assign each source row the same per-file line number used by declarations."""
    indexed = lines.withColumn("__source_row_id", F.monotonically_increasing_id())
    return indexed.withColumn(
        _SOURCE_LINE_NUMBER,
        F.row_number().over(
            Window.partitionBy("__source_path").orderBy("__source_row_id")
        ),
    ).drop("__source_row_id")


def _validate_record_order(
    lines: DataFrame, module_definition: ModuleDefinition
) -> None:
    """Reject records that move backwards in the module's declared record order."""
    order = F.array(*(F.lit(record_type) for record_type in module_definition.record_order))
    ranked = lines.withColumn(
        "__record_order",
        F.array_position(order, F.substring("value", 1, 5)),
    )
    previous_max = Window.partitionBy("__source_path").orderBy(
        _SOURCE_LINE_NUMBER
    ).rowsBetween(Window.unboundedPreceding, -1)
    out_of_order = ranked.where(
        F.col("__record_order") < F.max("__record_order").over(previous_max)
    )
    if out_of_order.limit(1).count():
        raise ValueError(
            "Module I records do not follow the declared record order "
            f"{module_definition.record_order}"
        )


def _spark_read_path(source: str) -> str:
    """Use Hadoop's S3A scheme for S3 input paths."""
    if source.startswith("s3://"):
        return f"s3a://{source[len('s3://') :]}"
    return source


def _canonical_source_path(source: str) -> str:
    """Normalize source and Spark-reported paths to a comparable URI."""
    path = _spark_read_path(source)
    parsed = urlsplit(path)
    if parsed.scheme in {"", "file"}:
        local_path = Path(unquote(parsed.path if parsed.scheme else path)).resolve()
        return local_path.as_uri()

    normalized_path = quote(unquote(parsed.path), safe="/:@")
    return f"{parsed.scheme.lower()}://{parsed.netloc.lower()}{normalized_path}".rstrip(
        "/"
    )


def _parse_record(
    lines: DataFrame,
    record_type: str,
    *,
    module_definition: ModuleDefinition,
    headers: DataFrame | None = None,
) -> DataFrame:
    """Parse one detail record type and order columns by its table definition."""
    fields = {
        field.field_name: field
        for field in module_definition.fields
        if field.record_type == record_type
    }
    frame = lines.where(F.substring("value", 1, 5) == record_type)
    expressions = {name: _field_expression(field) for name, field in fields.items()}

    if record_type in module_definition.detail_record_types and headers is None:
        raise ValueError(
            f"A {module_definition.header_record_type} header is required "
            "to parse detail records"
        )
    definition = get_table_definition(record_type.lower())
    parsed = frame.select(
        F.col("__source_path"),
        F.col("value").alias(_SOURCE_LINE_COLUMN),
        *(expressions[name].alias(name) for name in expressions),
    )
    if headers is None:
        return parsed.select(
            F.col("__source_path"),
            F.col(_SOURCE_LINE_COLUMN),
            *(F.col(column.name) for column in definition.columns),
        )

    header_names = {
        "codigo_entidad",
        "proceso",
        "fecha_referencia",
        "numero_referencia",
        "nombre_entidad",
    }
    joined = parsed.alias("record").join(
        headers.select("__source_path", *header_names).alias("header"),
        "__source_path",
    )
    detail_names = set(fields)
    return joined.select(
        F.col("record.__source_path").alias("__source_path"),
        F.col(f"record.{_SOURCE_LINE_COLUMN}").alias(_SOURCE_LINE_COLUMN),
        *(
            F.col(
                f"{'record' if column.name in detail_names else 'header'}.{column.name}"
            ).alias(column.name)
            for column in definition.columns
        ),
    )


def _record_level_validation_path(source: str | Sequence[str]) -> str:
    """Resolve the combined Parquet dataset for rejected source rows."""
    sources = [source] if isinstance(source, str) else list(source)
    if not sources:
        raise ValueError("At least one Module I source is required")

    parsed_sources = []
    for item in sources:
        source_path = _spark_read_path(item).rstrip("/")
        marker = "/staging/input/"
        if marker not in source_path:
            raise ValueError(
                "Cannot infer record-level validation path: source must include "
                "'/staging/input/'"
            )
        prefix, relative_path = source_path.split(marker, 1)
        match = re.search(_DECLARATIONS_FILE.file_pattern, relative_path)
        if match is not None:
            file_date = match.group("date")
        else:
            # Older entity/module paths remain supported, including layouts with
            # the date directory below the module directory.
            parts = relative_path.split("/")
            legacy_layout = (
                len(parts) >= 5
                and parts[0] == "entidad"
                and parts[1]
                and parts[2] == "modulo"
                and parts[3]
            )
            if not legacy_layout:
                raise ValueError(
                    "Cannot infer validation output path: source must use "
                    "'/staging/input/<date>/E<entity>-MODULE<module>-S<submission>.txt' "
                    "or the legacy entity/module path"
                )
            file_date = next(
                (part for part in parts if re.fullmatch(r"\d{8}", part)), None
            )
        parsed_sources.append((prefix, file_date))

    prefixes = {prefix for prefix, _ in parsed_sources}
    dates = {file_date for _, file_date in parsed_sources if file_date is not None}
    if len(prefixes) != 1 or len(dates) > 1:
        raise ValueError("All Module I sources must belong to the same input date and prefix")
    prefix = parsed_sources[0][0]
    if dates:
        return f"{prefix}/staging/temp/{next(iter(dates))}/validations_all.parquet"
    # Legacy source layouts without a date directory have no date to scope by.
    return f"{prefix}/staging/temp/validations_all.parquet"


def _field_expression(field):
    value = F.trim(F.substring("value", field.start_position, field.length))
    if field.field_format.startswith("9"):
        target_type = T.LongType() if field.length >= 10 else T.IntegerType()
        return value.cast(target_type)
    return value


__all__ = ("ingest_module_i",)
