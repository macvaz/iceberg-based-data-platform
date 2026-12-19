"""Reusable table, column, and data-domain definitions."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Literal

from .types import DataType


@dataclass(frozen=True, slots=True)
class DomainValue:
    """One allowed value of a coded column, with its explanation."""

    code: str
    description: str


@dataclass(frozen=True, slots=True)
class ColumnDefinition:
    """One column: its type, constraints and (optionally) the list of allowed codes.

    `desc` explains the column as a whole; `domain` lists the allowed codes
    with their own explanation. An empty `domain` means the column is not coded.
    A null is always allowed in a nullable column, whatever `domain` says.
    """

    name: str
    dtype: DataType
    nullable: bool = False
    desc: str = ""
    length: int | None = None
    domain: tuple[DomainValue, ...] = ()
    domain_expr: str = ""

    @property
    def codes(self) -> tuple[str, ...]:
        return tuple(v.code for v in self.domain)

    @property
    def size_bytes(self) -> int:
        """Return the column's maximum ASCII payload size in bytes."""
        if self.dtype.kind == "boolean":
            return 1
        if self.dtype.kind in ("string", "binary") and self.dtype.byte_width is None:
            if self.length is None:
                raise ValueError(
                    f"Column {self.name!r} needs a declared length to compute "
                    "its record size"
                )
            return self.length
        if self.dtype.kind == "binary":
            return self.dtype.byte_width
        if self.dtype.kind in ("integer", "floating"):
            return self.dtype.bit_width // 8
        if self.dtype.kind == "timestamp":
            return 8
        if self.dtype.kind == "date":
            return 4
        if self.dtype.kind == "decimal":
            return 16 if self.dtype.precision > 18 else 8
        raise ValueError(
            f"Cannot compute a fixed record size for column {self.name!r} "
            f"with type {self.dtype}"
        )

    def describe(self, code: str) -> str:
        for v in self.domain:
            if v.code == code:
                return v.description
        raise KeyError(f"{self.name}: unknown code {code!r}")

    def to_field(self):
        """Convert this definition to a PyArrow field for Arrow-based adapters."""
        import pyarrow as pa

        metadata: dict[str, str] = {}
        if self.desc:
            metadata["doc"] = self.desc
        if self.length is not None:
            metadata["max_length"] = str(self.length)
        if self.domain_expr:
            metadata["domain_expr"] = self.domain_expr
        if self.domain:
            metadata["codes"] = ",".join(self.codes)
            metadata["code_descriptions"] = json.dumps(
                {v.code: v.description for v in self.domain}
            )
        return pa.field(
            self.name,
            _to_arrow_type(pa, self.dtype),
            nullable=self.nullable,
            metadata=metadata or None,
        )


@dataclass(frozen=True, slots=True)
class TableDefinition:
    """Named table definition, key columns, and identity partitions."""

    name: str
    columns: tuple[ColumnDefinition, ...]
    business_key: tuple[str, ...] = ()
    description: str = ""
    partition_columns: tuple[str, ...] = ()
    records_per_business_key: int | None = None
    format: Literal["iceberg"] = "iceberg"

    def __post_init__(self) -> None:
        if self.format != "iceberg":
            raise ValueError("format must be 'iceberg'")
        if self.records_per_business_key is not None and (
            isinstance(self.records_per_business_key, bool)
            or not isinstance(self.records_per_business_key, int)
            or self.records_per_business_key < 3
        ):
            raise ValueError(
                "records_per_business_key must be an integer of at least 3"
            )
        if len(self.partition_columns) != len(set(self.partition_columns)):
            raise ValueError("Partition columns must be unique")
        column_names = {column.name for column in self.columns}
        unknown_partitions = set(self.partition_columns) - column_names
        if unknown_partitions:
            raise ValueError(
                "Unknown partition columns: " + ", ".join(sorted(unknown_partitions))
            )
        nullable_partitions = {
            column.name
            for column in self.columns
            if column.nullable and column.name in self.partition_columns
        }
        if nullable_partitions:
            raise ValueError(
                "Partition columns cannot be nullable: "
                + ", ".join(sorted(nullable_partitions))
            )

    def to_schema(self):
        """Return a PyArrow schema for existing Arrow-based consumers.

        The table definition itself is backend-independent; this compatibility
        adapter is imported lazily so consumers of definitions do not need
        PyArrow unless they explicitly request an Arrow schema.
        """
        import pyarrow as pa

        metadata = {"table": self.name}
        if self.description:
            metadata["doc"] = self.description
        if self.business_key:
            metadata["business_key"] = ",".join(self.business_key)
        return pa.schema([c.to_field() for c in self.columns], metadata=metadata)

    @property
    def record_size_bytes(self) -> int:
        """Return the sum of column payload sizes for one maximum-length record."""
        return sum(column.size_bytes for column in self.columns)


__all__ = (
    "ColumnDefinition",
    "DomainValue",
    "TableDefinition",
)


def _to_arrow_type(pa, dtype: DataType):
    if dtype.kind == "boolean":
        return pa.bool_()
    if dtype.kind == "integer":
        return getattr(pa, f"int{dtype.bit_width}")()
    if dtype.kind == "floating":
        return getattr(pa, f"float{dtype.bit_width}")()
    if dtype.kind == "string":
        return pa.string()
    if dtype.kind == "binary":
        return (
            pa.binary(dtype.byte_width) if dtype.byte_width is not None else pa.binary()
        )
    if dtype.kind == "timestamp":
        return pa.timestamp(dtype.unit, tz=dtype.timezone)
    if dtype.kind == "date":
        return pa.date32()
    if dtype.kind == "decimal":
        return pa.decimal128(dtype.precision, dtype.scale)
    raise ValueError(f"Unsupported Arrow type: {dtype}")
