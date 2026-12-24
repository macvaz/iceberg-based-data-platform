"""Generate synthetic rows and write or merge them into catalog tables."""

from __future__ import annotations

from datamodel.defaults import (
    DEFAULT_FPROCESO,
    DEFAULT_HOLDER_ID,
    IDENTIFICADOR_TITULAR,
)
from datamodel.tables.registry import get_table_definition
from pyspark.sql import SparkSession

from jobs.catalog.catalog_management import SparkCatalog
from jobs.data_generator.generate import generate_dataframe
from jobs.etls.commons.merge import merge_dataframe

MERGE_ROW_COUNT = 1000


def generate_and_write(
    table_name: str,
    row_count: int,
    namespace: str = "modeled",
    mode: str = "append",
    seed: int | None = None,
    fproceso: int | None = None,
    spark: SparkSession | None = None,
) -> object:
    """Generate and write a registered table using Spark.

    Pass an existing session to run this function from a notebook or a larger job.
    """
    definition = get_table_definition(table_name)
    if definition.partition_columns:
        if definition.partition_columns != ("fproceso",):
            raise ValueError(
                "Synthetic generation currently supports only a single 'fproceso' partition"
            )
        if fproceso is None:
            raise ValueError(
                f"A fproceso value is required for the partitioned {table_name} table"
            )
        year, month_number = divmod(fproceso, 100)
        if year < 1 or not 1 <= month_number <= 12:
            raise ValueError("fproceso must be in YYYYMM format")
        field_values = {
            "fproceso": (fproceso,),
            IDENTIFICADOR_TITULAR: (DEFAULT_HOLDER_ID,),
        }
    else:
        if fproceso is not None:
            raise ValueError(
                "fproceso can only be used with a fproceso-partitioned table"
            )
        field_values = {}

    catalog = SparkCatalog(spark)
    dataframe = generate_dataframe(
        spark if spark is not None else catalog.spark,
        definition,
        row_count=row_count,
        field_values=field_values,
        seed=seed,
    )
    return catalog.write(table_name, namespace, dataframe, mode=mode)


def generate_and_merge(
    table_name: str,
    namespace: str = "modeled",
    seed: int | None = None,
    fproceso: int | None = None,
    spark: SparkSession | None = None,
) -> object:
    """Generate and merge 1,000 rows, optionally using an existing session."""
    definition = get_table_definition(table_name)
    column_names = {column.name for column in definition.columns}
    field_values = {}

    if definition.partition_columns:
        if definition.partition_columns != ("fproceso",):
            raise ValueError(
                "Synthetic generation currently supports only a single 'fproceso' partition"
            )
        fproceso = DEFAULT_FPROCESO if fproceso is None else fproceso
        year, month_number = divmod(fproceso, 100)
        if year < 1 or not 1 <= month_number <= 12:
            raise ValueError("fproceso must be in YYYYMM format")
        field_values["fproceso"] = (fproceso,)
    elif fproceso is not None:
        raise ValueError("fproceso can only be used with a fproceso-partitioned table")

    if IDENTIFICADOR_TITULAR in column_names:
        field_values[IDENTIFICADOR_TITULAR] = (DEFAULT_HOLDER_ID,)

    catalog = SparkCatalog(spark)
    dataframe = generate_dataframe(
        spark if spark is not None else catalog.spark,
        definition,
        row_count=MERGE_ROW_COUNT,
        field_values=field_values,
        seed=seed,
    )
    return merge_dataframe(dataframe, definition, namespace)


__all__ = ("generate_and_merge", "generate_and_write")
