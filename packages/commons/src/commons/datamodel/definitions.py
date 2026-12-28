"""Reusable table, column, data-domain, and file-field definitions."""

from __future__ import annotations

from dataclasses import dataclass, fields
from typing import Literal

from .types import DataType


@dataclass(frozen=True, slots=True)
class FileField:
    """One field in a fixed-width file record."""

    record_type: str
    field_number: str
    field_name: str
    field_format: str
    start_position: int
    length: int
    domain: tuple[DomainValue, ...] = ()
    domain_expr: str = ""
    fixed_value: str | None = None
    domain_ref: str = ""
    value_from: Literal[
        "file_date", "file_year_month", "record_type", "entity"
    ] | None = None
    sequence_start: int | None = None

    @property
    def end_position(self) -> int:
        return self.start_position + self.length - 1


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
    domain_ref: str = ""
    domain_expr: str = ""
    min_value: int | None = None
    max_value: int | None = None

    def __repr__(self) -> str:
        return _repr_without_none(self)

    def __post_init__(self) -> None:
        if self.min_value is None and self.max_value is None:
            return
        if self.dtype.kind != "integer" or self.dtype.bit_width != 32:
            raise ValueError("min_value and max_value are only supported for int32")
        for name, value in (
            ("min_value", self.min_value),
            ("max_value", self.max_value),
        ):
            if value is not None and (
                isinstance(value, bool)
                or not isinstance(value, int)
                or not -(2**31) <= value <= 2**31 - 1
            ):
                raise ValueError(f"{name} must be a valid int32 value")
        if (
            self.min_value is not None
            and self.max_value is not None
            and self.min_value > self.max_value
        ):
            raise ValueError("min_value cannot be greater than max_value")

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
        if self.dtype.kind == "binary" and self.dtype.byte_width is not None:
            return self.dtype.byte_width
        if self.dtype.kind in ("integer", "floating"):
            assert self.dtype.bit_width is not None  # Validated by DataType.
            return self.dtype.bit_width // 8
        if self.dtype.kind == "timestamp":
            return 8
        if self.dtype.kind == "date":
            return 4
        if self.dtype.kind == "decimal":
            assert self.dtype.precision is not None  # Validated by DataType.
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


type JoinField = str | tuple[str, str]


@dataclass(frozen=True, slots=True)
class RelationshipTarget:
    """One table joined from a relationship's containing source table."""

    table: str
    join_fields: tuple[JoinField, ...]
    join_type: Literal["inner", "left", "right", "full"] = "left"

    def __post_init__(self) -> None:
        if not self.table:
            raise ValueError("Relationship target table cannot be empty")
        if not self.join_fields:
            raise ValueError("A relationship target requires join fields")
        for field in self.join_fields:
            if isinstance(field, str):
                valid = bool(field)
            else:
                valid = (
                    isinstance(field, tuple)
                    and len(field) == 2
                    and all(isinstance(name, str) and name for name in field)
                )
            if not valid:
                raise ValueError(
                    "Join fields must be non-empty names or "
                    "(source, target) pairs"
                )
        if self.join_type not in {"inner", "left", "right", "full"}:
            raise ValueError(f"Unsupported relationship join type: {self.join_type}")


@dataclass(frozen=True, slots=True)
class RelationshipDefinition:
    """A named relationship from its containing table to one or more targets."""

    id: str
    targets: tuple[RelationshipTarget, ...]
    attribution: Literal["holder", "operation"]

    def __post_init__(self) -> None:
        if not self.id:
            raise ValueError("Relationship ID cannot be empty")
        if not self.targets:
            raise ValueError("A relationship requires at least one target")
        if self.attribution not in {"holder", "operation"}:
            raise ValueError(f"Unsupported relationship attribution: {self.attribution}")


@dataclass(frozen=True, slots=True)
class TableDefinition:
    """Named table definition, key columns, and identity partitions."""

    name: str
    columns: tuple[ColumnDefinition, ...]
    business_key: tuple[str, ...] = ()
    description: str = ""
    partition_columns: tuple[str, ...] = ()
    records_per_business_key: int | None = None
    relationships: tuple[RelationshipDefinition, ...] = ()
    format: Literal["iceberg"] = "iceberg"

    def __repr__(self) -> str:
        return _repr_without_none(self)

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

    @property
    def record_size_bytes(self) -> int:
        """Return the sum of column payload sizes for one maximum-length record."""
        return sum(column.size_bytes for column in self.columns)


def _repr_without_none(instance: ColumnDefinition | TableDefinition) -> str:
    values = (
        f"{field.name}={value!r}"
        for field in fields(instance)
        if (value := getattr(instance, field.name)) is not None
    )
    return f"{type(instance).__name__}({', '.join(values)})"


__all__ = (
    "ColumnDefinition",
    "DomainValue",
    "FileField",
    "JoinField",
    "RelationshipDefinition",
    "RelationshipTarget",
    "TableDefinition",
)
