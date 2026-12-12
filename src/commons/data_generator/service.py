"""TableDefinition-driven synthetic data generation for catalog tables."""

from __future__ import annotations

from commons.datamodel.definitions import get_table_definition
from etl.data_generator.generate import generate_dataframe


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

    # Import lazily because the API route also imports this generator service.
    from pyspark.sql import SparkSession

    from api.services.spark_connect import SparkConnectCatalog

    catalog = SparkConnectCatalog()
    spark = SparkSession.builder.remote(catalog.connect_url).getOrCreate()
    dataframe = generate_dataframe(
        spark,
        definition,
        row_count=row_count,
        field_values=field_values,
        seed=seed,
    )
    return catalog.write(table_name, namespace, dataframe, mode=mode)
