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


def get_table_metadata(name: str) -> TableMetadata:
    """Resolve metadata for a registered Lance table."""
    from commons.datamodel.aggregated_risk import AGGREGATED_RISK_TABLE

    tables = {AGGREGATED_RISK_TABLE.name: AGGREGATED_RISK_TABLE}
    try:
        return tables[name]
    except KeyError as error:
        raise KeyError(f"Unknown table metadata: {name}") from error
