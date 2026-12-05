"""Reusable table, column, and data-domain definitions."""

from __future__ import annotations

import json
from dataclasses import dataclass

import pyarrow as pa


@dataclass(frozen=True, slots=True)
class DomainValue:
    """One allowed value of a coded column, with its explanation."""

    code: str
    description: str


@dataclass(frozen=True, slots=True)
class ColumnDefinition:
    """One column: its type, constraints and (optionally) the list of allowed codes.

    `desc` explains the column as a whole; `values` lists the allowed codes
    with their own explanation. An empty `values` means the column is not coded.
    A null is always allowed in a nullable column, whatever `values` says.
    """

    name: str
    dtype: pa.DataType
    nullable: bool = False
    desc: str = ""
    length: int | None = None
    domain: tuple[DomainValue, ...] = ()

    @property
    def codes(self) -> tuple[str, ...]:
        return tuple(v.code for v in self.values)

    def describe(self, code: str) -> str:
        for v in self.values:
            if v.code == code:
                return v.description
        raise KeyError(f"{self.name}: unknown code {code!r}")

    def to_field(self) -> pa.Field:
        metadata: dict[str, str] = {}
        if self.desc:
            metadata["doc"] = self.desc
        if self.length is not None:
            metadata["max_length"] = str(self.length)
        if self.values:
            metadata["codes"] = ",".join(self.codes)
            metadata["code_descriptions"] = json.dumps({v.code: v.description for v in self.values})
        return pa.field(self.name, self.dtype, nullable=self.nullable, metadata=metadata or None)


@dataclass(frozen=True, slots=True)
class TableDefinition:
    """Named table definition and its primary-key columns."""

    name: str
    columns: tuple[ColumnDefinition, ...]
    primary_key: tuple[str, ...] = ()
    description: str = ""

    def to_schema(self) -> pa.Schema:
        metadata = {"table": self.name}
        if self.description:
            metadata["doc"] = self.description
        if self.primary_key:
            metadata["primary_key"] = ",".join(self.primary_key)
        return pa.schema([c.to_field() for c in self.columns], metadata=metadata)

__all__ = (
    "ColumnDefinition",
    "DomainValue",
    "TableDefinition",
)
