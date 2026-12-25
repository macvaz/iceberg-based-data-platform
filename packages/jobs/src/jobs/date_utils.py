"""Date parsing helpers shared by job command-line interfaces."""

from __future__ import annotations

from datetime import datetime


def validate_file_date(file_date: str) -> str:
    """Require a real calendar date represented exactly as YYYYMMDD."""
    if not isinstance(file_date, str):
        raise TypeError("file_date must be a string in YYYYMMDD format")
    try:
        parsed_date = datetime.strptime(file_date, "%Y%m%d")
    except ValueError as error:
        raise ValueError(
            "file_date must be a valid date in YYYYMMDD format"
        ) from error
    if parsed_date.strftime("%Y%m%d") != file_date:
        raise ValueError("file_date must be a valid date in YYYYMMDD format")
    return file_date
