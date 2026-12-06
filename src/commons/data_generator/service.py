"""TableDefinition-driven synthetic data generation for Lance tables."""

from __future__ import annotations

import lance

from commons.data_generator import generate_table
from commons.datamodel.definitions import get_table_definition
from commons.lance.catalog import LanceCatalog, get_lance_storage_options


def generate_and_write(
    table_name: str,
    row_count: int,
    namespace: str = "curated",
    mode: str = "append",
    seed: int | None = None,
    month: int | None = None,
) -> lance.LanceDataset:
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

    table = generate_table(
        definition,
        field_values=field_values,
        row_count=row_count,
        seed=seed,
    )

    catalog = LanceCatalog(namespace)
    if definition.partition_columns:
        return catalog.write_partitioned_batch(
            table_name,
            partition_value=month,
            rows=table.to_pylist(),
            mode=mode,
        )

    location = catalog.get_location(table_name)
    return lance.write_dataset(
        table,
        location,
        schema=definition.to_schema(),
        mode=mode,
        storage_options=get_lance_storage_options(),
    )
