"""Reusable table, column, and data-domain definitions."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Literal

import pyarrow as pa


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
    dtype: pa.DataType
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
        if pa.types.is_boolean(self.dtype):
            return 1
        if (
            pa.types.is_string(self.dtype)
            or pa.types.is_large_string(self.dtype)
            or pa.types.is_binary(self.dtype)
            or pa.types.is_large_binary(self.dtype)
        ):
            if self.length is None:
                raise ValueError(
                    f"Column {self.name!r} needs a declared length to compute "
                    "its record size"
                )
            return self.length
        if pa.types.is_fixed_size_binary(self.dtype):
            return self.dtype.byte_width
        bit_width = getattr(self.dtype, "bit_width", None)
        if bit_width is not None and bit_width % 8 == 0:
            return bit_width // 8
        raise ValueError(
            f"Cannot compute a fixed record size for column {self.name!r} "
            f"with type {self.dtype}"
        )

    def describe(self, code: str) -> str:
        for v in self.domain:
            if v.code == code:
                return v.description
        raise KeyError(f"{self.name}: unknown code {code!r}")

    def to_field(self) -> pa.Field:
        metadata: dict[str, str] = {}
        if self.desc:
            metadata["doc"] = self.desc
        if self.length is not None:
            metadata["max_length"] = str(self.length)
        if self.domain_expr:
            metadata["domain_expr"] = self.domain_expr
        if self.domain:
            metadata["codes"] = ",".join(self.codes)
            metadata["code_descriptions"] = json.dumps({v.code: v.description for v in self.domain})
        return pa.field(self.name, self.dtype, nullable=self.nullable, metadata=metadata or None)


@dataclass(frozen=True, slots=True)
class TableDefinition:
    """Named table definition, key columns, indexes, and identity partitions."""

    name: str
    columns: tuple[ColumnDefinition, ...]
    business_key: tuple[str, ...] = ()
    description: str = ""
    partition_columns: tuple[str, ...] = ()
    index_columns: tuple[str, ...] = ()
    records_per_business_key: int | None = None
    format: Literal["lance", "iceberg"] = "lance"

    def __post_init__(self) -> None:
        if self.format not in ("lance", "iceberg"):
            raise ValueError("format must be either 'lance' or 'iceberg'")
        if self.records_per_business_key is not None and (
            isinstance(self.records_per_business_key, bool)
            or not isinstance(self.records_per_business_key, int)
            or self.records_per_business_key < 3
        ):
            raise ValueError("records_per_business_key must be an integer of at least 3")
        if len(self.partition_columns) != len(set(self.partition_columns)):
            raise ValueError("Partition columns must be unique")
        if len(self.index_columns) != len(set(self.index_columns)):
            raise ValueError("Index columns must be unique")
        column_names = {column.name for column in self.columns}
        unknown_partitions = set(self.partition_columns) - column_names
        if unknown_partitions:
            raise ValueError(
                "Unknown partition columns: "
                + ", ".join(sorted(unknown_partitions))
            )
        unknown_indexes = set(self.index_columns) - column_names
        if unknown_indexes:
            raise ValueError(
                "Unknown index columns: " + ", ".join(sorted(unknown_indexes))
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

    def to_schema(self) -> pa.Schema:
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


def get_table_definition(name: str) -> TableDefinition:
    """Resolve a registered table definition by its name."""
    definitions = {definition.name: definition for definition in list_table_definitions()}
    try:
        return definitions[name]
    except KeyError as error:
        raise KeyError(f"Unknown table definition: {name}") from error


def list_table_definitions() -> tuple[TableDefinition, ...]:
    """Return the table definitions registered in the datamodel package."""
    from commons.datamodel import TABLE_DEFINITIONS

    return TABLE_DEFINITIONS


__all__ = (
    "ColumnDefinition",
    "DomainValue",
    "TableDefinition",
    "get_table_definition",
    "list_table_definitions",
)
