"""Discover individual input files for ingestion."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

import boto3


def discover_source_files(source: str, *, file_date: str | None = None) -> list[str]:
    """Return source files, optionally restricted to a YYYYMMDD path segment."""
    if file_date is not None:
        _validate_file_date(file_date)

    if source.startswith(("s3://", "s3a://")):
        files = _discover_s3_files(source)
    else:
        path = Path(source)
        if path.is_file():
            files = [str(path)]
        elif path.is_dir():
            files = sorted(
                str(item)
                for item in path.rglob("*")
                if item.is_file() and not _is_spark_metadata(item.name)
            )
        else:
            raise FileNotFoundError(f"Input file or directory does not exist: {source}")

    if file_date is None:
        return files
    return [item for item in files if _has_date_segment(item, file_date)]


def _validate_file_date(file_date: str) -> None:
    """Require a real calendar date represented exactly as YYYYMMDD."""
    if not isinstance(file_date, str):
        raise TypeError("file_date must be a string in YYYYMMDD format")
    try:
        parsed_date = datetime.strptime(file_date, "%Y%m%d")
    except ValueError as error:
        raise ValueError("file_date must be a valid date in YYYYMMDD format") from error
    if parsed_date.strftime("%Y%m%d") != file_date:
        raise ValueError("file_date must be a valid date in YYYYMMDD format")


def _has_date_segment(source: str, file_date: str) -> bool:
    """Match a date directory, not an incidental date in a filename."""
    if source.startswith(("s3://", "s3a://")):
        parts = urlsplit(source).path.split("/")
    else:
        parts = Path(source).parts
    return file_date in parts


def _discover_s3_files(source: str) -> list[str]:
    """List S3 objects under a prefix, preserving a direct object input."""
    parsed = urlsplit(source)
    bucket = parsed.netloc
    key = parsed.path.lstrip("/")
    if not bucket:
        raise ValueError(f"Invalid S3 source URI: {source}")

    client = boto3.client("s3")
    prefix = key.rstrip("/")
    paginator = client.get_paginator("list_objects_v2")
    keys = [
        item["Key"]
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix)
        for item in page.get("Contents", ())
        if item.get("Key")
        and not item["Key"].endswith("/")
        and not _is_spark_metadata(item["Key"].rsplit("/", 1)[-1])
    ]
    # A source without a trailing slash may be either an object or a prefix.
    # Prefer an exact object; otherwise only include descendants of the prefix.
    if key and not key.endswith("/") and key in keys:
        return [f"s3://{bucket}/{key}"]

    directory_prefix = f"{prefix}/" if prefix else ""
    return sorted(
        f"s3://{bucket}/{object_key}"
        for object_key in keys
        if object_key.startswith(directory_prefix)
    )


def _is_spark_metadata(filename: str) -> bool:
    """Exclude marker and checksum files created by Spark output writers."""
    return (
        filename == "_SUCCESS"
        or filename.startswith(("_started_", "_committed_"))
        or filename.endswith(".crc")
    )


__all__ = ("discover_source_files",)
