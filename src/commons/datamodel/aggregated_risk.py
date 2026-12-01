"""Metadata for the ``aggregated_risk`` partitioned table."""

import pyarrow as pa

from commons.lance.table_metadata import PartitionColumn, TableMetadata

SCHEMA = pa.schema(
    [
        pa.field("month", pa.int32(), nullable=False),
        pa.field("client_id", pa.int64(), nullable=False),
        pa.field("amount", pa.float64(), nullable=False),
    ],
    metadata={"lance.table.name": "aggregated_risk", "lance.format": "lance"},
)

AGGREGATED_RISK_TABLE = TableMetadata(
    name="aggregated_risk",
    namespace="curated",
    schema=SCHEMA,
    partition_columns=(PartitionColumn("month", "identity"),),
)
