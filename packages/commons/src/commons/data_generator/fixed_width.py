"""Formatting and writing utilities for fixed-width text files."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from os import PathLike
from pathlib import Path
from typing import Any

from commons.datamodel.definitions import FileField

_PIC_FORMAT = re.compile(r"(?P<category>[X9])\((?P<length>\d+)\)", re.IGNORECASE)


def format_fixed_width_record(
    fields: Iterable[FileField],
    record_type: str,
    values: Mapping[str, Any],
) -> str:
    """Format one record according to its field positions and PIC formats."""
    record_fields = sorted(
        (field for field in fields if field.record_type == record_type),
        key=lambda field: field.start_position,
    )
    if not record_fields:
        raise ValueError(f"No fields defined for record type {record_type!r}")

    record: list[str] = []
    expected_start = 1
    expected_names = {field.field_name for field in record_fields}
    required_names = {
        field.field_name for field in record_fields if field.fixed_value is None
    }
    if not required_names <= values.keys() or not values.keys() <= expected_names:
        missing = required_names - values.keys()
        unknown = values.keys() - expected_names
        details = []
        if missing:
            details.append("missing values: " + ", ".join(sorted(missing)))
        if unknown:
            details.append("unknown values: " + ", ".join(sorted(unknown)))
        raise ValueError(f"Invalid values for {record_type}: {'; '.join(details)}")

    for field in record_fields:
        if field.start_position != expected_start:
            raise ValueError(
                f"{record_type} fields must be contiguous from position 1; "
                f"{field.field_name!r} starts at {field.start_position}"
            )
        match = _PIC_FORMAT.fullmatch(field.field_format.strip())
        if match is None or int(match.group("length")) != field.length:
            raise ValueError(
                f"Invalid PIC format or length for field {field.field_name!r}"
            )
        value = values.get(field.field_name, field.fixed_value)
        if value is None:
            formatted = " " * field.length
        elif match.group("category").upper() == "X":
            formatted = _format_alphanumeric(value, field.length, field.field_name)
        else:
            formatted = _format_numeric(value, field.length, field.field_name)
        record.append(formatted)
        expected_start = field.end_position + 1

    return "".join(record)


def write_fixed_width_file(
    path: str | PathLike[str],
    fields: Iterable[FileField],
    records: Iterable[tuple[str, Mapping[str, Any]]],
) -> int:
    """Write formatted records as ASCII lines and return the number written."""
    file_fields = tuple(fields)
    count = 0
    with Path(path).open("w", encoding="ascii", newline="") as output:
        for record_type, values in records:
            output.write(format_fixed_width_record(file_fields, record_type, values))
            output.write("\n")
            count += 1
    return count


def _format_alphanumeric(value: Any, width: int, field_name: str) -> str:
    text = str(value)
    if len(text) > width:
        raise ValueError(
            f"Value for {field_name!r} exceeds its {width}-character field"
        )
    try:
        text.encode("ascii")
    except UnicodeEncodeError as error:
        raise ValueError(f"Value for {field_name!r} must contain ASCII only") from error
    if any(character in "\r\n" for character in text):
        raise ValueError(f"Value for {field_name!r} cannot contain line breaks")
    return text.ljust(width)


def _format_numeric(value: Any, width: int, field_name: str) -> str:
    if isinstance(value, bool):
        raise TypeError(f"Value for numeric field {field_name!r} must be digits")
    text = str(value)
    if not text.isascii() or not text.isdigit():
        raise ValueError(f"Value for numeric field {field_name!r} must be digits")
    if len(text) > width:
        raise ValueError(
            f"Value for {field_name!r} exceeds its {width}-digit field"
        )
    return text.zfill(width)


__all__ = ("format_fixed_width_record", "write_fixed_width_file")
