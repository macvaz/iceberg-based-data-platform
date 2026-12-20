"""Generate fixed-width CRG Module I text files."""

from __future__ import annotations

import random
import string
from collections.abc import Iterator, Mapping
from os import PathLike

from commons.data_generator import format_fixed_width_record
from commons.env import required_env
from datamodel.files.crg.module_i import (
    MODULE_I_DETAIL_RECORD_TYPES,
    MODULE_I_FIELDS,
    MODULE_I_HEADER_RECORD_TYPE,
    MODULE_I_TRAILER_RECORD_TYPE,
)
from pyspark.sql import SparkSession

from jobs.catalog.spark_session import create_spark_connect_session
from jobs.data_generator.helpers import expression_values

_ALPHANUMERIC = string.ascii_uppercase + string.digits


def generate_fixed_width_file(
    output_name: str | PathLike[str],
    *,
    detail_counts: Mapping[str, int] | None = None,
    seed: int | None = None,
    spark: SparkSession | None = None,
) -> str:
    """Generate Module I records and write them to the staging S3 prefix.

    By default, one of each detail record is generated. When ``detail_counts``
    is provided, omitted detail types have a count of zero. Spark writes a
    single part file under ``staging/<output name>/``.
    """
    filename = str(output_name)
    if not filename or filename in {".", ".."} or "/" in filename or "\\" in filename:
        raise ValueError("output_name must be a filename, not a path")

    counts = _validated_detail_counts(detail_counts)
    rng = random.Random(seed)
    records = [
        (
            sequence,
            format_fixed_width_record(
                MODULE_I_FIELDS,
                record_type,
                _random_record_values(record_type, rng),
            ),
        )
        for sequence, record_type in enumerate(_module_i_records(counts))
    ]
    bucket = required_env("ICEBERG_CATALOG_BUCKET")
    session = spark or create_spark_connect_session(app_name="fixed-width-generator")

    destination = f"s3a://{bucket}/staging/{filename}"
    (
        session.createDataFrame(records, schema=("sequence", "value"))
        .orderBy("sequence")
        .coalesce(1)
        .select("value")
        .write.mode("overwrite")
        .text(destination)
    )
    return f"s3://{bucket}/staging/{filename}"


def _validated_detail_counts(
    detail_counts: Mapping[str, int] | None,
) -> dict[str, int]:
    if detail_counts is None:
        return {record_type: 1 for record_type in MODULE_I_DETAIL_RECORD_TYPES}

    unknown = set(detail_counts) - set(MODULE_I_DETAIL_RECORD_TYPES)
    if unknown:
        raise ValueError(
            "Unknown Module I detail record types: " + ", ".join(sorted(unknown))
        )

    counts = {record_type: 0 for record_type in MODULE_I_DETAIL_RECORD_TYPES}
    for record_type, count in detail_counts.items():
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError(f"Count for {record_type} must be a non-negative integer")
        counts[record_type] = count
    return counts


def _module_i_records(
    detail_counts: Mapping[str, int],
) -> Iterator[str]:
    yield MODULE_I_HEADER_RECORD_TYPE
    for record_type in MODULE_I_DETAIL_RECORD_TYPES:
        for _ in range(detail_counts[record_type]):
            yield record_type
    yield MODULE_I_TRAILER_RECORD_TYPE


def _random_record_values(record_type: str, rng: random.Random) -> dict[str, str]:
    fields = [field for field in MODULE_I_FIELDS if field.record_type == record_type]
    values = {}
    for field in fields:
        if field.field_name == "tipo_registro":
            value = record_type
        elif field.field_name.startswith("reservado"):
            value = ""
        elif field.domain:
            value = rng.choice(
                tuple(domain_value.code for domain_value in field.domain)
            )
        elif field.domain_expr:
            value = expression_values(
                field.domain_expr,
                count=1,
                seed=rng.getrandbits(32),
            )[0]
        elif field.field_format.startswith("9"):
            value = "".join(rng.choices(string.digits, k=field.length))
        else:
            value = "".join(rng.choices(_ALPHANUMERIC, k=field.length))
        values[field.field_name] = value
    return values


__all__ = ("generate_fixed_width_file",)
