"""Mappings between PyArrow and Spark SQL types."""

from __future__ import annotations

import pyarrow as pa


def arrow_type_to_spark_type(dtype: pa.DataType, column_name: str = "value") -> str:
    """Convert a supported PyArrow type to its Spark SQL type."""
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_integer(dtype):
        return "BIGINT" if dtype.bit_width == 64 else "INT"
    if pa.types.is_floating(dtype):
        return "DOUBLE" if dtype.bit_width == 64 else "FLOAT"
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "STRING"
    if (
        pa.types.is_binary(dtype)
        or pa.types.is_large_binary(dtype)
        or pa.types.is_fixed_size_binary(dtype)
    ):
        return "BINARY"
    if pa.types.is_timestamp(dtype):
        return "TIMESTAMP_LTZ" if dtype.tz is not None else "TIMESTAMP_NTZ"
    if pa.types.is_date(dtype):
        return "DATE"
    if pa.types.is_decimal(dtype):
        return f"DECIMAL({dtype.precision},{dtype.scale})"
    raise ValueError(f"Unsupported Spark SQL type for column {column_name!r}: {dtype}")


__all__ = ("arrow_type_to_spark_type",)
