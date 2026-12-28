"""DuckDB-backed storage for API table descriptions."""

from __future__ import annotations

import json
import os
import re
from dataclasses import asdict
from functools import lru_cache
from threading import RLock
from typing import Any

import duckdb
from commons.datamodel.definitions import (
    ColumnDefinition,
    DomainValue,
    RelationshipDefinition,
    RelationshipTarget,
    TableDefinition,
)
from commons.datamodel.types import DataType
from datamodel.tables.registry import list_table_definitions as seed_definitions


def _serialize_definition(definition: TableDefinition) -> str:
    return json.dumps(
        {
            "name": definition.name,
            "description": definition.description,
            "format": definition.format,
            "business_key": definition.business_key,
            "records_per_business_key": definition.records_per_business_key,
            "partition_columns": definition.partition_columns,
            "relationships": [
                {
                    "id": relationship.id,
                    "attribution": relationship.attribution,
                    "targets": [
                        {
                            "table": target.table,
                            "join_fields": target.join_fields,
                            "join_type": target.join_type,
                        }
                        for target in relationship.targets
                    ],
                }
                for relationship in definition.relationships
            ],
            "columns": [
                {
                    "name": column.name,
                    "dtype": asdict(column.dtype),
                    "nullable": column.nullable,
                    "desc": column.desc,
                    "length": column.length,
                    "min_value": column.min_value,
                    "max_value": column.max_value,
                    "domain": [
                        {"code": value.code, "description": value.description}
                        for value in column.domain
                    ],
                    "domain_ref": column.domain_ref,
                    "domain_expr": column.domain_expr,
                }
                for column in definition.columns
            ],
        }
    )


def _deserialize_dtype(dtype: dict[str, Any] | str) -> DataType:
    """Restore project types, including string formats stored by older versions."""
    if isinstance(dtype, dict):
        if dtype.get("kind") == "array" and isinstance(dtype.get("element_type"), dict):
            dtype = {**dtype, "element_type": _deserialize_dtype(dtype["element_type"])}
        return DataType(**dtype)

    if dtype in {"bool", "boolean"}:
        return DataType("boolean")
    if match := re.fullmatch(r"(u?int)(8|16|32|64)", dtype):
        return DataType("integer", bit_width=int(match.group(2)))
    if match := re.fullmatch(r"float(32|64)", dtype):
        return DataType("floating", bit_width=int(match.group(1)))
    if dtype in {"string", "large_string"}:
        return DataType("string")
    if dtype.startswith("array<") and dtype.endswith(">"):
        return DataType("array", element_type=_deserialize_dtype(dtype[6:-1]))
    if dtype in {"binary", "large_binary"}:
        return DataType("binary")
    if match := re.fullmatch(r"fixed_size_binary\[(\d+)\]", dtype):
        return DataType("binary", byte_width=int(match.group(1)))
    if dtype.startswith("timestamp[") and dtype.endswith("]"):
        timestamp_type = dtype[len("timestamp[") : -1]
        unit, separator, timezone = timestamp_type.partition(", tz=")
        if unit not in ("s", "ms", "us", "ns"):
            raise ValueError("timestamp unit must be s, ms, us, or ns")
        return DataType(
            "timestamp", unit=unit, timezone=timezone if separator else None
        )
    if dtype in {"date", "date32"}:
        return DataType("date")
    if match := re.fullmatch(r"decimal(?:128)?\((\d+),\s*(\d+)\)", dtype):
        return DataType(
            "decimal", precision=int(match.group(1)), scale=int(match.group(2))
        )
    raise ValueError(f"Unsupported serialized data type: {dtype!r}")


def _deserialize_definition(payload: str) -> TableDefinition:
    data: dict[str, Any] = json.loads(payload)
    return TableDefinition(
        name=data["name"],
        description=data["description"],
        format=data["format"],
        business_key=tuple(data["business_key"]),
        records_per_business_key=data["records_per_business_key"],
        partition_columns=tuple(data["partition_columns"]),
        relationships=tuple(
            RelationshipDefinition(
                id=relationship["id"],
                attribution=relationship["attribution"],
                targets=tuple(
                    RelationshipTarget(
                        table=target["table"],
                        join_fields=tuple(
                            (
                                (field["source"], field["target"])
                                if isinstance(field, dict)
                                else tuple(field)
                                if isinstance(field, list)
                                else field
                            )
                            for field in target["join_fields"]
                        ),
                        join_type=target["join_type"],
                    )
                    for target in relationship["targets"]
                ),
            )
            for relationship in data.get("relationships", ())
        ),
        columns=tuple(
            ColumnDefinition(
                name=column["name"],
                dtype=_deserialize_dtype(column["dtype"]),
                nullable=column["nullable"],
                desc=column["desc"],
                length=column["length"],
                min_value=column.get("min_value"),
                max_value=column.get("max_value"),
                domain=tuple(DomainValue(**value) for value in column["domain"]),
                domain_ref=column.get("domain_ref", ""),
                domain_expr=column["domain_expr"],
            )
            for column in data["columns"]
        ),
    )


class TableDescriptionStore:
    """Store and retrieve table definitions from a DuckDB table."""

    def __init__(
        self,
        database: str = ":memory:",
        definitions: tuple[TableDefinition, ...] | None = None,
    ) -> None:
        self._connection = duckdb.connect(database)
        self._lock = RLock()
        self._connection.execute(
            """
            CREATE TABLE IF NOT EXISTS table_descriptions (
                table_name VARCHAR PRIMARY KEY,
                ordinal INTEGER NOT NULL,
                payload VARCHAR NOT NULL
            )
            """
        )
        self.seed(seed_definitions() if definitions is None else definitions)

    def seed(self, definitions: tuple[TableDefinition, ...]) -> None:
        """Replace stored descriptions with the supplied application definitions."""
        rows = [
            (definition.name, ordinal, _serialize_definition(definition))
            for ordinal, definition in enumerate(definitions)
        ]
        with self._lock:
            self._connection.execute("BEGIN TRANSACTION")
            try:
                self._connection.execute("DELETE FROM table_descriptions")
                if rows:
                    self._connection.executemany(
                        """
                        INSERT INTO table_descriptions (table_name, ordinal, payload)
                        VALUES (?, ?, ?)
                        """,
                        rows,
                    )
                self._connection.execute("COMMIT")
            except Exception:
                self._connection.execute("ROLLBACK")
                raise

    def list_table_definitions(self) -> tuple[TableDefinition, ...]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT payload
                FROM table_descriptions
                ORDER BY ordinal
                """
            ).fetchall()
        return tuple(_deserialize_definition(row[0]) for row in rows)

    def get_table_definition(self, name: str) -> TableDefinition:
        with self._lock:
            row = self._connection.execute(
                "SELECT payload FROM table_descriptions WHERE table_name = ?",
                [name],
            ).fetchone()
        if row is None:
            raise KeyError(f"Unknown table definition: {name}")
        return _deserialize_definition(row[0])


@lru_cache(maxsize=1)
def _default_store() -> TableDescriptionStore:
    return TableDescriptionStore(
        database=os.getenv("TABLE_DESCRIPTIONS_DB", ":memory:")
    )


def get_table_definition(name: str) -> TableDefinition:
    """Resolve a supported table definition from DuckDB."""
    return _default_store().get_table_definition(name)


def list_table_definitions() -> tuple[TableDefinition, ...]:
    """Return the supported table definitions stored in DuckDB."""
    return _default_store().list_table_definitions()


__all__ = (
    "TableDescriptionStore",
    "get_table_definition",
    "list_table_definitions",
)
