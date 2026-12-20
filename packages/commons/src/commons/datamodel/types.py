"""Project-owned types used by shared table definitions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

TypeKind = Literal[
    "array",
    "boolean",
    "integer",
    "floating",
    "string",
    "binary",
    "timestamp",
    "date",
    "decimal",
]


@dataclass(frozen=True, slots=True)
class DataType:
    """A backend-independent data type.

    Parameters are meaningful only for the matching kind: ``bit_width`` for
    integer/floating types, ``unit`` and ``timezone`` for timestamps,
    ``byte_width`` for fixed-size binary, ``precision``/``scale`` for decimals,
    and ``element_type`` for arrays.
    """

    kind: TypeKind
    bit_width: int | None = None
    unit: Literal["s", "ms", "us", "ns"] | None = None
    timezone: str | None = None
    byte_width: int | None = None
    precision: int | None = None
    scale: int | None = None
    element_type: DataType | None = None

    def __post_init__(self) -> None:
        if self.kind == "array" and self.element_type is None:
            raise ValueError("array types require an element_type")
        if self.kind == "integer" and self.bit_width not in (8, 16, 32, 64):
            raise ValueError("integer bit_width must be 8, 16, 32, or 64")
        if self.kind == "floating" and self.bit_width not in (32, 64):
            raise ValueError("floating bit_width must be 32 or 64")
        if self.kind == "timestamp" and self.unit not in ("s", "ms", "us", "ns"):
            raise ValueError("timestamp unit must be s, ms, us, or ns")
        if (
            self.kind == "binary"
            and self.byte_width is not None
            and self.byte_width < 0
        ):
            raise ValueError("binary byte_width cannot be negative")
        if self.kind == "decimal":
            if self.precision is None or self.scale is None:
                raise ValueError("decimal types require precision and scale")
            if self.precision < 1 or not 0 <= self.scale <= self.precision:
                raise ValueError("decimal precision/scale are invalid")

    def __str__(self) -> str:
        if self.kind == "array":
            return f"array<{self.element_type}>"
        if self.kind == "integer":
            return f"int{self.bit_width}"
        if self.kind == "floating":
            return "float32" if self.bit_width == 32 else "float64"
        if self.kind == "timestamp":
            timezone = f", tz={self.timezone}" if self.timezone else ""
            return f"timestamp[{self.unit}{timezone}]"
        if self.kind == "binary" and self.byte_width is not None:
            return f"fixed_size_binary[{self.byte_width}]"
        if self.kind == "decimal":
            return f"decimal({self.precision}, {self.scale})"
        return self.kind

    def __repr__(self) -> str:
        values = (
            f"{name}={value!r}"
            for name in (
                "kind",
                "bit_width",
                "unit",
                "timezone",
                "byte_width",
                "precision",
                "scale",
                "element_type",
            )
            if (value := getattr(self, name)) is not None
        )
        return f"DataType({', '.join(values)})"


def boolean() -> DataType:
    return DataType("boolean")


def array(element_type: DataType) -> DataType:
    return DataType("array", element_type=element_type)


def int8() -> DataType:
    return DataType("integer", bit_width=8)


def int16() -> DataType:
    return DataType("integer", bit_width=16)


def int32() -> DataType:
    return DataType("integer", bit_width=32)


def int64() -> DataType:
    return DataType("integer", bit_width=64)


def float32() -> DataType:
    return DataType("floating", bit_width=32)


def float64() -> DataType:
    return DataType("floating", bit_width=64)


def string() -> DataType:
    return DataType("string")


def binary(byte_width: int | None = None) -> DataType:
    return DataType("binary", byte_width=byte_width)


def timestamp(
    unit: Literal["s", "ms", "us", "ns"] = "us", timezone: str | None = None
) -> DataType:
    return DataType("timestamp", unit=unit, timezone=timezone)


def date() -> DataType:
    return DataType("date")


def decimal(precision: int, scale: int) -> DataType:
    return DataType("decimal", precision=precision, scale=scale)


__all__ = (
    "DataType",
    "TypeKind",
    "array",
    "binary",
    "boolean",
    "date",
    "decimal",
    "float32",
    "float64",
    "int8",
    "int16",
    "int32",
    "int64",
    "string",
    "timestamp",
)
