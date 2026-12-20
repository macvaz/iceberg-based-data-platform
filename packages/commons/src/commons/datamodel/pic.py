"""Convert mainframe fixed-width PIC formats to project data types."""

from __future__ import annotations

import re

from commons.datamodel.types import DataType, decimal

_PIC_FORMAT = re.compile(r"(?P<category>[X9])\((?P<length>\d+)\)", re.IGNORECASE)
_INTEGER_WIDTHS = (
    (2, 8),
    (4, 16),
    (9, 32),
    (18, 64),
)


def mainframe_type_to_data_type(file_type: str) -> DataType:
    """Convert a display PIC format such as ``X(12)`` or ``9(8)``.

    Alphanumeric fields become strings. Unsigned display numerics become the
    smallest signed project integer type that can represent every value with
    that many digits; wider values become scale-zero decimals.
    """
    match = _PIC_FORMAT.fullmatch(file_type.strip())
    if match is None:
        raise ValueError(f"Unsupported mainframe file type: {file_type!r}")

    category = match.group("category").upper()
    length = int(match.group("length"))
    if length < 1:
        raise ValueError(f"Mainframe field length must be positive: {file_type!r}")
    if category == "X":
        return DataType("string")

    for max_digits, bit_width in _INTEGER_WIDTHS:
        if length <= max_digits:
            return DataType("integer", bit_width=bit_width)
    return decimal(length, 0)


__all__ = ("mainframe_type_to_data_type",)
