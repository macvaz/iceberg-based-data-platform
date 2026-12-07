"""TableDefinition-driven synthetic data generation for catalog tables."""

from __future__ import annotations

import lance
import pyarrow as pa

from commons.data_generator import iter_generate_batches
from commons.datamodel.definitions import get_table_definition
from commons.iceberg import IcebergCatalog
from commons.lance.catalog import LanceCatalog, get_lance_storage_options


def generate_and_write(
    table_name: str,
    row_count: int,
    namespace: str = "curated",
    mode: str = "append",
    seed: int | None = None,
    month: int | None = None,
) -> object:
    """Generate a table by definition name and write it to its catalog location."""
    definition = get_table_definition(table_name)
    if definition.partition_columns:
        if definition.partition_columns != ("month",):
            raise ValueError(
                "Synthetic generation currently supports only a single 'month' partition"
            )
        if month is None:
            raise ValueError(
                "A month value is required for the partitioned aggregated_risk table"
            )
        year, month_number = divmod(month, 100)
        if year < 1 or not 1 <= month_number <= 12:
            raise ValueError("month must be in YYYYMM format")
        field_values = {"month": (month,)}
    else:
        if month is not None:
            raise ValueError("month can only be used with a month-partitioned table")
        field_values = {}

    schema = definition.to_schema()
    batches = iter_generate_batches(
        definition, field_values=field_values, row_count=row_count, seed=seed
    )
    batch_reader = pa.RecordBatchReader.from_batches(schema, batches)

    if definition.format == "iceberg":
        return IcebergCatalog(namespace).write(table_name, batch_reader, mode=mode)

    catalog = LanceCatalog(namespace)
    if definition.partition_columns:
        dataset = catalog.write_partitioned_batch(
            table_name,
            partition_value=month,
            batches=batch_reader,
            mode=mode,
        )
    else:
        location = catalog.get_location(table_name)
        dataset = lance.write_dataset(
            batch_reader,
            location,
            schema=schema,
            mode=mode,
            storage_options=get_lance_storage_options(),
        )

    for column in definition.index_columns:
        dataset.create_scalar_index(column, "BTREE", replace=True)
    return dataset
