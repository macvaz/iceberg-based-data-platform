"""Metadata types for Lance tables."""

from __future__ import annotations

from dataclasses import dataclass

import pyarrow as pa


@dataclass(frozen=True)
class PartitionColumn:
    """One identity or range partition column."""

    name: str
    partition_type: str = "identity"


@dataclass(frozen=True)
class TableMetadata:
    """PyArrow schema and catalog metadata for a Lance table."""

    name: str
    namespace: str
    schema: pa.Schema
    partition_columns: tuple[PartitionColumn, ...] = ()

    @property
    def namespace_properties(self) -> dict[str, str]:
        properties: dict[str, str] = {}
        if self.partition_columns:
            import json

            properties["lance.partition-table"] = "true"
            properties["lance.partition-columns"] = json.dumps(
                [
                    {
                        "col_name": partition.name,
                        "partition_type": partition.partition_type,
                    }
                    for partition in self.partition_columns
                ],
                separators=(",", ":"),
            )
        return properties


def get_table_metadata(name: str, namespace: str = "curated") -> TableMetadata:
    """Resolve metadata for a registered Lance table."""
    from commons.datamodel.definitions import get_table_definition

    try:
        definition = get_table_definition(name)
    except KeyError as error:
        raise KeyError(f"Unknown table metadata: {name}") from error
    return TableMetadata(
        name=definition.name,
        namespace=namespace,
        schema=definition.to_schema(),
        partition_columns=tuple(
            PartitionColumn(column_name)
            for column_name in definition.partition_columns
        ),
    )
