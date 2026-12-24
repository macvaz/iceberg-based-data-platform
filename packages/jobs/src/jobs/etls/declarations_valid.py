"""Build valid declaration records with metadata from each file header."""

from __future__ import annotations

from collections.abc import Iterable
from urllib.parse import urlsplit, urlunsplit

from datamodel.files import get_file_definition
from datamodel.modules.registry import ModuleDefinition, list_module_definitions
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.catalog.spark_session import create_spark_connect_session

_FILE_KEY = ("presentadora", "modulo", "fecha_envio", "envio")
_VALID_DEFINITION = get_file_definition("declarationes_validas.parquet")
_FULL_REGISTER = "__full_register"
_HEADER_COUNT = "__header_count"


def declarations_valid(
    source: str,
    *,
    output_path: str | None = None,
    spark: SparkSession | None = None,
) -> str:
    """Write detail declarations enriched with metadata from their file headers."""
    session = spark or create_spark_connect_session(app_name="declarations-valid")
    declarations = session.read.parquet(_spark_read_path(source))
    _require_columns(declarations, (*_FILE_KEY, "tipo_registro", "registro"))

    definitions = _module_definitions_by_code(list_module_definitions())
    module_codes = {
        row["modulo"]
        for row in declarations.select("modulo").distinct().collect()
        for _ in (0,)
    }
    missing_definitions = sorted(
        code for code in module_codes if code is None or code.upper() not in definitions
    )
    if missing_definitions:
        raise ValueError(
            "No module header layout is registered for module(s): "
            + ", ".join(str(code) for code in missing_definitions)
        )

    declarations = declarations.withColumn(
        _FULL_REGISTER, F.concat(F.col("tipo_registro"), F.col("registro"))
    )
    headers = _extract_headers(declarations, definitions)
    header_fields = tuple(
        field for field in _VALID_DEFINITION.fields if field.source == "header"
    )
    header_counts = headers.groupBy(*_FILE_KEY).agg(
        F.count(F.lit(1)).alias(_HEADER_COUNT),
        *(
            F.first(field.name, ignorenulls=False).alias(field.name)
            for field in header_fields
        ),
    )
    if header_counts.where(F.col(_HEADER_COUNT) > 1).limit(1).count():
        raise ValueError(
            "Each declaration file key must have exactly one header record "
            "ending in '000'; found duplicate headers"
        )

    missing_header = (
        declarations.select(*_FILE_KEY)
        .distinct()
        .join(header_counts.select(*_FILE_KEY), list(_FILE_KEY), "left_anti")
    )
    if missing_header.limit(1).count():
        raise ValueError(
            "Each declaration file key must have exactly one header record "
            "ending in '000'; found a file with no header"
        )
    missing_header_value = None
    for field in header_fields:
        is_missing = F.col(field.name).isNull() | (F.trim(F.col(field.name)) == "")
        missing_header_value = (
            is_missing
            if missing_header_value is None
            else missing_header_value | is_missing
        )
    if missing_header_value is not None and headers.where(
        missing_header_value
    ).limit(1).count():
        raise ValueError(
            "Header records must contain non-empty values for all YAML-declared "
            "header fields"
        )

    details = declarations.where(
        ~F.col("tipo_registro").endswith("000")
        & ~F.col("tipo_registro").endswith("990")
    )
    enriched = details.join(header_counts, list(_FILE_KEY), "inner")
    expressions = []
    for field in _VALID_DEFINITION.fields:
        source_column = field.capture
        if field.source not in {"header", "column"}:
            raise ValueError(
                f"Unsupported source {field.source!r} in "
                f"{_VALID_DEFINITION.name!r}"
            )
        if field.source == "header":
            source_column = field.name
        if source_column is None:
            raise ValueError(
                f"Field {field.name!r} in {_VALID_DEFINITION.name!r} "
                "requires a source column"
            )
        expressions.append(F.col(source_column).alias(field.name))
    enriched = enriched.select(*expressions)
    destination = output_path or _default_output_path(source)
    enriched.write.mode("overwrite").parquet(_spark_read_path(destination))
    return destination


def _extract_headers(
    declarations: DataFrame, definitions: dict[str, ModuleDefinition]
) -> DataFrame:
    """Parse ordered header fields from the reconstructed fixed-width record."""
    header_specs = tuple(
        field for field in _VALID_DEFINITION.fields if field.source == "header"
    )
    if not header_specs:
        raise ValueError(
            f"File definition {_VALID_DEFINITION.name!r} declares no header fields"
        )
    header_frames = []
    for code, definition in definitions.items():
        header_fields = tuple(
            field
            for field in definition.fields
            if field.record_type.endswith("000")
        )
        fields_by_name = {field.field_name: field for field in header_fields}
        required = {
            field.capture for field in header_specs if field.capture is not None
        }
        missing = required - fields_by_name.keys()
        if missing:
            raise ValueError(
                f"Module {definition.name!r} header layout is missing fields: "
                + ", ".join(sorted(missing))
            )

        parsed_header_fields = [
            F.substring(
                F.col(_FULL_REGISTER),
                field.start_position,
                field.length,
            ).alias(field.field_name)
            for field in (fields_by_name[name] for name in sorted(required))
        ]
        output_header_fields = [
            F.trim(F.col(field.capture)).alias(field.name)
            for field in header_specs
        ]
        frame = (
            declarations.where(
                (F.upper(F.col("modulo")) == code)
                & F.col("tipo_registro").endswith("000")
            )
            .select(*_FILE_KEY, *parsed_header_fields)
            .select(*_FILE_KEY, *output_header_fields)
        )
        header_frames.append(frame)

    if not header_frames:
        raise ValueError("No module header layouts are registered")
    combined = header_frames[0]
    for frame in header_frames[1:]:
        combined = combined.unionByName(frame)
    return combined


def _module_definitions_by_code(
    definitions: Iterable[ModuleDefinition],
) -> dict[str, ModuleDefinition]:
    """Map registered module schemas (for example, ``module_i``) to file codes."""
    by_code: dict[str, ModuleDefinition] = {}
    for definition in definitions:
        code = definition.name.rsplit("_", 1)[-1].upper()
        if code in by_code:
            raise ValueError(f"Duplicate module header layout for code {code!r}")
        by_code[code] = definition
    return by_code


def _require_columns(frame: DataFrame, required: tuple[str, ...]) -> None:
    missing = sorted(set(required) - set(frame.columns))
    if missing:
        raise ValueError(
            "declaraciones.parquet is missing required column(s): "
            + ", ".join(missing)
        )


def _spark_read_path(path: str) -> str:
    """Use Hadoop's S3A scheme for S3 paths."""
    if path.startswith("s3://"):
        return f"s3a://{path[len('s3://') :]}"
    return path


def _default_output_path(source: str) -> str:
    """Place the YAML-declared valid output beside a declaraciones.parquet input."""
    output_name = _VALID_DEFINITION.name
    source = source.rstrip("/")
    if source.rsplit("/", 1)[-1] == "declaraciones.parquet":
        parsed = urlsplit(source)
        parent = parsed.path.rsplit("/", 1)[0]
        return urlunsplit(
            (
                parsed.scheme,
                parsed.netloc,
                f"{parent}/{output_name}",
                "",
                "",
            )
        )
    return f"{source}/{output_name}"


__all__ = ("declarations_valid",)
