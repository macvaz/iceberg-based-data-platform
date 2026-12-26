"""Generate fixed-width files from registered module schemas."""

from __future__ import annotations

import re
import secrets
from collections.abc import Mapping
from datetime import datetime
from os import PathLike

import boto3
from commons.env import required_env
from datamodel.files import get_file_definition
from datamodel.modules.registry import ModuleDefinition, get_module_definition
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.catalog.spark_session import create_spark_connect_session
from jobs.data_generator.helpers import expression_domain_value

_MODULE_I = get_module_definition("module_i")
_DECLARATIONS_FILE = get_file_definition("crg", "declaraciones.parquet")
_MAX_SPARK_SEED = (1 << 63) - 1


def generate_fixed_width_file(
    module_name: str | PathLike[str],
    *,
    entity: str,
    file_date: str,
    submission: int = 1,
    risk_records: int | None = None,
    detail_counts: Mapping[str, int] | None = None,
    wrong_records: int = 0,
    seed: int | None = None,
    spark: SparkSession | None = None,
) -> str:
    """Generate records for a registered module and write them to staging.

    ``risk_records`` is the number of complete DI001/DI002/DI003 operation
    groups to generate. By default, one group is generated. When
    ``detail_counts`` is supplied, omitted detail types have a count of zero,
    except DI001, which is included for each requested ``risk_records`` group.
    ``wrong_records`` adds that many unmatched records of each detail type.
    Spark writes a single part file, which is published using the filename
    declared by ``declaraciones.parquet``:
    ``<date>/E<entity>-MODULE<module>-S<submission>.txt``.
    """
    module_name = str(module_name)
    if (
        not module_name.strip()
        or module_name in {".", ".."}
        or "/" in module_name
        or "\\" in module_name
    ):
        raise ValueError("module_name must be a name, not a path")
    if (
        not isinstance(entity, str)
        or not entity.strip()
        or len(entity) > 4
        or any(char in entity for char in "/-\\")
    ):
        raise ValueError("entity must contain 1 to 4 characters")
    if (
        isinstance(submission, bool)
        or not isinstance(submission, int)
        or submission < 0
    ):
        raise ValueError("submission must be a non-negative integer")
    if not isinstance(file_date, str):
        raise TypeError("file_date must be a string in YYYYMMDD format")
    try:
        parsed_date = datetime.strptime(file_date, "%Y%m%d")
    except ValueError as error:
        raise ValueError("file_date must be a valid date in YYYYMMDD format") from error
    if parsed_date.strftime("%Y%m%d") != file_date:
        raise ValueError("file_date must be a valid date in YYYYMMDD format")
    module_label = (
        module_name[:-4] if module_name.lower().endswith(".txt") else module_name
    )
    if module_label.lower().startswith(("module-", "module_", "modulo_", "modulo-")):
        module_label = module_label[len("module-") :]
    elif module_label.lower().startswith("module"):
        module_label = module_label[len("module") :]
    elif module_label.lower().startswith("modulo"):
        module_label = module_label[len("modulo") :]
    if not module_label.strip() or any(char in module_label for char in "/-\\"):
        raise ValueError("module_name must produce a valid filename module")
    try:
        module_definition = get_module_definition(f"module_{module_label.lower()}")
    except KeyError as error:
        raise ValueError(f"Unknown module: {module_name}") from error
    module_label = module_definition.name.removeprefix("module_")
    output_filename = f"E{entity}-MODULE{module_label}-S{submission}.txt"
    relative_filename = f"{file_date}/{output_filename}"
    if re.search(_DECLARATIONS_FILE.file_pattern, relative_filename) is None:
        raise ValueError(
            "Generated filename does not match the declaraciones.parquet convention"
        )

    counts = _validated_detail_counts(
        detail_counts,
        risk_records,
        wrong_records,
        module_definition=module_definition,
    )
    bucket = required_env("ICEBERG_CATALOG_BUCKET")
    session = spark or create_spark_connect_session(app_name="fixed-width-generator")
    output_prefix = f"staging/input/{file_date}"
    temporary_prefix = f"{output_prefix}/_spark_output_{secrets.token_hex(8)}"

    try:
        (
            _module_i_dataframe(
                session,
                counts,
                seed,
                entity,
                wrong_records,
                file_date=file_date,
                module_definition=module_definition,
            )
            .orderBy("sequence")
            .coalesce(1)
            .select("value")
            .write.mode("overwrite")
            .text(f"s3a://{bucket}/{temporary_prefix}")
        )
        _publish_named_file(
            bucket,
            temporary_prefix,
            f"{output_prefix}/{output_filename}",
        )
    except Exception:
        _delete_s3_prefix(bucket, temporary_prefix)
        raise
    return f"s3://{bucket}/{output_prefix}/{output_filename}"


def _publish_named_file(bucket: str, temporary_prefix: str, output_key: str) -> None:
    """Move Spark's part file to the convention-compliant S3 object key."""
    client = boto3.client("s3")
    paginator = client.get_paginator("list_objects_v2")
    objects = [
        item["Key"]
        for page in paginator.paginate(Bucket=bucket, Prefix=temporary_prefix)
        for item in page.get("Contents", ())
        if item.get("Key")
    ]
    part_files = [
        key
        for key in objects
        if key.rsplit("/", 1)[-1].startswith("part-") and key.endswith(".txt")
    ]
    try:
        if len(part_files) != 1:
            raise RuntimeError(
                "Expected exactly one Spark text part file in temporary output"
            )
        client.copy_object(
            Bucket=bucket,
            CopySource={"Bucket": bucket, "Key": part_files[0]},
            Key=output_key,
        )
    finally:
        if objects:
            client.delete_objects(
                Bucket=bucket,
                Delete={"Objects": [{"Key": key} for key in objects]},
            )


def _delete_s3_prefix(bucket: str, prefix: str) -> None:
    """Remove any remaining temporary Spark output after a failed publish."""
    client = boto3.client("s3")
    paginator = client.get_paginator("list_objects_v2")
    objects = [
        item["Key"]
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
        for item in page.get("Contents", ())
        if item.get("Key")
    ]
    if objects:
        client.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": key} for key in objects]},
        )


def _validated_detail_counts(
    detail_counts: Mapping[str, int] | None,
    risk_records: int | None,
    wrong_records: int = 0,
    *,
    module_definition: ModuleDefinition = _MODULE_I,
) -> dict[str, int]:
    if (
        isinstance(wrong_records, bool)
        or not isinstance(wrong_records, int)
        or wrong_records < 0
    ):
        raise ValueError("wrong_records must be a non-negative integer")

    record_types = module_definition.detail_record_types
    counts = {record_type: 0 for record_type in record_types}
    has_detail_counts = detail_counts is not None
    detail_counts = detail_counts or {}
    unknown = set(detail_counts) - set(record_types)
    if unknown:
        module_label = module_definition.display_name.replace("Modulo_", "Module ")
        raise ValueError(
            f"Unknown {module_label} detail record types: "
            + ", ".join(sorted(unknown))
        )
    for record_type, count in detail_counts.items():
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError(f"Count for {record_type} must be a non-negative integer")
        counts[record_type] = count

    if module_definition.name == _MODULE_I.name:
        if not has_detail_counts:
            counts["DI001"] = 1
            default_risk_count = 1 if risk_records is None else risk_records
            counts["DI002"] = counts["DI003"] = default_risk_count
        risk_types = {"DI002", "DI003"}
        separate_risk_counts = set(detail_counts) & risk_types
        if separate_risk_counts:
            raise ValueError(
                "Use risk_records for both DI002 and DI003; "
                "do not set them separately"
            )
    elif not has_detail_counts:
        count = 1 if risk_records is None else risk_records
        counts = {record_type: count for record_type in record_types}

    if risk_records is not None:
        if (
            isinstance(risk_records, bool)
            or not isinstance(risk_records, int)
            or risk_records < 0
        ):
            raise ValueError("risk_records must be a non-negative integer")
        if module_definition.name == _MODULE_I.name and (
            "DI001" in detail_counts and counts["DI001"] != risk_records
        ):
            raise ValueError(
                "DI001 count must match risk_records so each operation has "
                "one DI001, DI002, and DI003 record"
            )
        if module_definition.name == _MODULE_I.name:
            counts["DI001"] = counts["DI002"] = counts["DI003"] = risk_records
        else:
            for record_type in record_types:
                if record_type in detail_counts and counts[record_type] != risk_records:
                    raise ValueError(
                        f"{record_type} count must match risk_records"
                    )
                counts[record_type] = risk_records
    for record_type in record_types:
        counts[record_type] += wrong_records
    return counts


def _module_i_dataframe(
    spark: SparkSession,
    detail_counts: Mapping[str, int],
    seed: int | None,
    entity: str,
    wrong_records: int = 0,
    *,
    file_date: str | None = None,
    module_definition: ModuleDefinition = _MODULE_I,
) -> DataFrame:
    """Build ordered record lines as Spark expressions, without driver rows."""
    sequence_start = 1
    record_type_ranges: list[tuple[str, int, int, int]] = []
    for record_type in module_definition.detail_record_types:
        record_count = detail_counts.get(record_type, 0)
        sequence_end = sequence_start + record_count
        record_type_ranges.append(
            (
                record_type,
                sequence_start,
                sequence_end,
                max(0, record_count - wrong_records),
            )
        )
        sequence_start = sequence_end
    trailer_sequence = sequence_start
    total_records = trailer_sequence + 1

    # Spark hash expressions take a signed 64-bit seed. A fresh seed keeps
    # unseeded runs distinct while an explicit seed remains repeatable.
    spark_seed = (
        secrets.randbelow(_MAX_SPARK_SEED) if seed is None else seed % _MAX_SPARK_SEED
    )
    records = spark.range(total_records).withColumn(
        "record_type",
        _record_type_expression(
            record_type_ranges, trailer_sequence, module_definition
        ),
    )
    record_starts = {
        record_type: start for record_type, start, _, _ in record_type_ranges
    }
    is_module_i = module_definition.name == _MODULE_I.name
    operation_count = detail_counts.get("DI001", 0) if is_module_i else 0
    matched_operation_count = max(0, operation_count - wrong_records)
    matched_counts = {
        record_type: matched_count
        for record_type, _, _, matched_count in record_type_ranges
    }

    line_by_type = None
    record_types = module_definition.record_order
    for record_index, record_type in enumerate(record_types):
        operation_index = None
        if is_module_i and record_type in {"DI001", "DI002", "DI003"}:
            local_index = F.col("id") - record_starts[record_type]
            matched_count = matched_counts[record_type]
            if record_type == "DI001":
                operation_index = local_index
            else:
                # Matched risks reuse the corresponding DI001 operation code.
                # The appended wrong records use indexes beyond the matched
                # DI001 range, so they cannot resolve to a DI001 in this file.
                matched_index = (
                    F.pmod(local_index, F.lit(matched_operation_count))
                    if matched_operation_count
                    else local_index
                )
                unmatched_index = (
                    local_index - F.lit(matched_count) + F.lit(operation_count)
                )
                operation_index = F.when(
                    local_index < matched_count, matched_index
                ).otherwise(unmatched_index)
        fields = sorted(
            (
                field
                for field in module_definition.fields
                if field.record_type == record_type
            ),
            key=lambda field: field.start_position,
        )
        line = F.concat(
            *(
                _field_expression(
                    field,
                    record_index * 100 + index,
                    spark_seed,
                    entity,
                    operation_index,
                    file_date=file_date,
                )
                for index, field in enumerate(fields)
            )
        )
        branch = F.when(F.col("record_type") == record_type, line)
        line_by_type = (
            branch
            if line_by_type is None
            else line_by_type.when(F.col("record_type") == record_type, line)
        )

    return records.select(
        F.col("id").alias("sequence"),
        line_by_type.otherwise(F.lit("")).alias("value"),
    )


def _record_type_expression(
    detail_ranges: list[tuple[str, int, int, int]],
    trailer_sequence: int,
    module_definition: ModuleDefinition = _MODULE_I,
):
    expression = F.when(
        F.col("id") == 0, F.lit(module_definition.header_record_type)
    )
    for record_type, start, end, _ in detail_ranges:
        if start < end:
            expression = expression.when(
                (F.col("id") >= start) & (F.col("id") < end),
                F.lit(record_type),
            )
    return expression.otherwise(F.lit(module_definition.trailer_record_type))


def _field_expression(
    field,
    field_index: int,
    seed: int,
    entity: str,
    operation_index=None,
    file_date: str | None = None,
):
    if field.value_from is not None:
        if file_date is None or len(file_date) != 8 or not file_date.isdigit():
            raise ValueError(
                f"Field {field.field_name!r} requires file_date in YYYYMMDD format"
            )
        value = (
            file_date
            if field.value_from == "file_date"
            else file_date[:6]
        )
        return F.rpad(F.lit(value), field.length, " ")
    if field.fixed_value is not None:
        # A configured literal overrides domain- and expression-based values.
        return F.rpad(F.lit(field.fixed_value), field.length, " ")
    if field.domain_expr == "EMPTY":
        return F.lit(" " * field.length)
    if field.field_name == "tipo_registro":
        return F.lit(field.record_type)
    if field.field_name in {"codigo_entidad", "entidad_declarante"}:
        return F.rpad(F.lit(entity), field.length, " ")
    if (
        field.field_name == "codigo_operacion"
        and operation_index is not None
        and field.domain_expr
    ):
        # Operation codes are ordinals, not random values: start at 1 and keep
        # the same sequence for every run, independent of the generation seed.
        value = expression_domain_value(
            field.domain_expr,
            operation_index + F.lit(1),
        )
        return F.rpad(value, field.length, " ")
    if field.field_name.startswith("reservado"):
        return F.lit(" " * field.length)

    random_index = F.xxhash64(
        F.col("id"),
        F.lit(seed),
        F.lit(field_index),
    )
    if field.domain:
        domain = tuple(value.code for value in field.domain)
        value = F.element_at(
            F.array(*(F.lit(item) for item in domain)),
            (F.pmod(random_index, F.lit(len(domain))) + 1).cast("int"),
        )
        return F.rpad(value, field.length, " ")
    if field.domain_expr:
        if field.field_name == "codigo_titular_riesgo":
            holder_index = operation_index if operation_index is not None else F.col("id")
            value = expression_domain_value(
                field.domain_expr,
                holder_index + F.lit(1),
                seed=0,
            )
            return F.rpad(value, field.length, " ")
        value = expression_domain_value(field.domain_expr, random_index, seed)
        return F.rpad(value, field.length, " ")
    if field.field_format.startswith("9"):
        return F.lpad(
            F.pmod(random_index, F.lit(min(1000, 10**field.length))).cast("string"),
            field.length,
            "0",
        )

    value = field.field_name[: field.length]
    return F.rpad(F.lit(value), field.length, " ")


__all__ = ("generate_fixed_width_file",)
