"""Generate synthetic rows and write or merge them into catalog tables."""

from __future__ import annotations

from datamodel.aggregated_risk.constants import (
    DEFAULT_HOLDER_ID,
    DEFAULT_MONTH,
    HOLDER_ID,
)
from datamodel.registry import get_table_definition
from pyspark.sql import SparkSession

from jobs.catalog.catalog_management import SparkConnectCatalog
from jobs.data_generator.generate import generate_dataframe
from jobs.etls.merge import merge_dataframe

MERGE_ROW_COUNT = 1000


def generate_and_write(
    table_name: str,
    row_count: int,
    namespace: str = "curated",
    mode: str = "append",
    seed: int | None = None,
    month: int | None = None,
) -> object:
    """Generate a registered table by name and write it using Spark Connect."""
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
        field_values = {"month": (month,), HOLDER_ID: (DEFAULT_HOLDER_ID,)}
    else:
        if month is not None:
            raise ValueError("month can only be used with a month-partitioned table")
        field_values = {}

    catalog = SparkConnectCatalog()
    session = SparkSession.builder.remote(catalog.connect_url).getOrCreate()
    dataframe = generate_dataframe(
        session,
        definition,
        row_count=row_count,
        field_values=field_values,
        seed=seed,
    )
    return catalog.write(table_name, namespace, dataframe, mode=mode)


def generate_and_merge(
    table_name: str,
    namespace: str = "curated",
    seed: int | None = None,
    month: int | None = None,
) -> object:
    """Generate 1,000 synthetic rows and merge them into a registered table."""
    definition = get_table_definition(table_name)
    column_names = {column.name for column in definition.columns}
    field_values = {}

    if definition.partition_columns:
        if definition.partition_columns != ("month",):
            raise ValueError(
                "Synthetic generation currently supports only a single 'month' partition"
            )
        month = DEFAULT_MONTH if month is None else month
        year, month_number = divmod(month, 100)
        if year < 1 or not 1 <= month_number <= 12:
            raise ValueError("month must be in YYYYMM format")
        field_values["month"] = (month,)
    elif month is not None:
        raise ValueError("month can only be used with a month-partitioned table")

    if HOLDER_ID in column_names:
        field_values[HOLDER_ID] = (DEFAULT_HOLDER_ID,)

    catalog = SparkConnectCatalog()
    session = SparkSession.builder.remote(catalog.connect_url).getOrCreate()
    dataframe = generate_dataframe(
        session,
        definition,
        row_count=MERGE_ROW_COUNT,
        field_values=field_values,
        seed=seed,
    )
    return merge_dataframe(dataframe, definition, namespace)


__all__ = ("generate_and_merge", "generate_and_write")
