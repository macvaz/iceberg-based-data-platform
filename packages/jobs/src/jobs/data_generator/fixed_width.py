"""Generate fixed-width CRG Module I text files."""

from __future__ import annotations

import random
import string
from collections.abc import Iterator, Mapping
from os import PathLike
from pathlib import Path

import boto3
from commons.data_generator import write_fixed_width_file
from commons.env import get_s3_storage_options, required_env
from datamodel.files.crg.module_i import (
    MODULE_I_DETAIL_RECORD_TYPES,
    MODULE_I_FIELDS,
    MODULE_I_HEADER_RECORD_TYPE,
    MODULE_I_TRAILER_RECORD_TYPE,
)

_ALPHANUMERIC = string.ascii_uppercase + string.digits


def generate_fixed_width_file(
    path: str | PathLike[str],
    *,
    detail_counts: Mapping[str, int] | None = None,
    seed: int | None = None,
) -> int:
    """Write a Module I file with one header, details, and one trailer.

    By default, one of each detail record is generated. When ``detail_counts``
    is provided, omitted detail types have a count of zero.
    """
    counts = _validated_detail_counts(detail_counts)
    rng = random.Random(seed)
    records = _module_i_records(counts, rng)
    return write_fixed_width_file(path, MODULE_I_FIELDS, records)


def upload_fixed_width_file_to_staging(path: str | PathLike[str]) -> str:
    """Upload a generated file to the configured lake bucket's staging prefix."""
    bucket = required_env("ICEBERG_CATALOG_BUCKET")
    storage_options = get_s3_storage_options()
    client = boto3.client(
        "s3",
        endpoint_url=storage_options["endpoint"],
        aws_access_key_id=storage_options["aws_access_key_id"],
        aws_secret_access_key=storage_options["aws_secret_access_key"],
        region_name=storage_options["region"],
    )
    source = Path(path)
    key = f"staging/{source.name}"
    client.upload_file(str(source), bucket, key)
    return f"s3://{bucket}/{key}"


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
    detail_counts: Mapping[str, int], rng: random.Random
) -> Iterator[tuple[str, dict[str, str]]]:
    yield MODULE_I_HEADER_RECORD_TYPE, _random_record_values(
        MODULE_I_HEADER_RECORD_TYPE, rng
    )
    for record_type in MODULE_I_DETAIL_RECORD_TYPES:
        for _ in range(detail_counts[record_type]):
            yield record_type, _random_record_values(record_type, rng)
    yield MODULE_I_TRAILER_RECORD_TYPE, _random_record_values(
        MODULE_I_TRAILER_RECORD_TYPE, rng
    )


def _random_record_values(record_type: str, rng: random.Random) -> dict[str, str]:
    fields = [field for field in MODULE_I_FIELDS if field.record_type == record_type]
    values = {}
    for field in fields:
        if field.field_name == "tipo_registro":
            value = record_type
        elif field.field_name.startswith("reservado"):
            value = ""
        elif field.field_format.startswith("9"):
            value = "".join(rng.choices(string.digits, k=field.length))
        else:
            value = "".join(rng.choices(_ALPHANUMERIC, k=field.length))
        values[field.field_name] = value
    return values


__all__ = (
    "generate_fixed_width_file",
    "upload_fixed_width_file_to_staging",
)
