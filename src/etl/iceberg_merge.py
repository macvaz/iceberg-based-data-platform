"""Replace Iceberg records by business key using Spark.

The aggregated-risk business key can have several detail rows. Replacing all of
those rows is therefore a partition rewrite, rather than a row-level MERGE on
``(month, holder_id)``: that MERGE would match multiple source and target rows.
"""

from __future__ import annotations

import argparse
from importlib import import_module
from typing import Any

from commons.datamodel.definitions import TableDefinition


def replace_business_keys(
    spark: Any,
    source: Any,
    table_identifier: str,
    table_definition: TableDefinition,
) -> None:
    """Replace every target row for business keys in ``source``.

    Source rows may contain multiple detail records for a business key. Existing
    rows for those keys are removed, while rows for other keys in the same month
    are retained. The business key and partition columns come from
    ``table_definition``. ``overwritePartitions`` submits all affected
    partitions in one Iceberg write/commit, rather than committing once for
    every changed key.

    The Spark session must have an Iceberg catalog configured and the target
    table registered in that catalog.
    """
    if table_definition.format != "iceberg":
        raise ValueError("Table definition must describe an Iceberg table")
    if not table_definition.business_key:
        raise ValueError("Table definition must declare a business key")
    if not table_definition.partition_columns:
        raise ValueError("Table definition must declare partition columns")

    business_key = table_definition.business_key
    partition_columns = table_definition.partition_columns
    if not set(partition_columns).issubset(business_key):
        raise ValueError(
            "Iceberg partition columns must be included in the business key"
        )

    target = spark.table(table_identifier)
    missing_target_columns = set(business_key) | set(partition_columns)
    missing_target_columns -= set(target.columns)
    if missing_target_columns:
        raise ValueError(
            "Target is missing key or partition columns: "
            + ", ".join(sorted(missing_target_columns))
        )

    missing_key_columns = set(business_key) - set(source.columns)
    if missing_key_columns:
        raise ValueError(
            "Source is missing business-key columns: "
            + ", ".join(sorted(missing_key_columns))
        )

    missing_data_columns = set(target.columns) - set(source.columns)
    if missing_data_columns:
        raise ValueError(
            "Source is missing target columns: "
            + ", ".join(sorted(missing_data_columns))
        )

    # Ignore source-only columns and use target column order for the union.
    source = source.select(*target.columns)
    changed_partitions = source.select(*partition_columns).distinct()
    changed_keys = source.select(*business_key).distinct()

    # Restrict the read/rewrite to partitions present in the incoming batch.
    affected_rows = target.join(
        changed_partitions,
        on=list(partition_columns),
        how="left_semi",
    )
    retained_rows = affected_rows.join(
        changed_keys,
        on=list(business_key),
        how="left_anti",
    )
    replacement = retained_rows.unionByName(source)

    # One write action handles every changed month, so a month is not committed
    # separately for each incoming business key.
    replacement.writeTo(table_identifier).overwritePartitions()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, help="Input Parquet path")
    parser.add_argument(
        "--target",
        default="curated.aggregated_risk",
        help="Registered Iceberg table identifier",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    try:
        SparkSession = import_module("pyspark.sql").SparkSession
    except ImportError as error:
        raise RuntimeError(
            "PySpark must be available in the Spark runtime; install/configure "
            "Spark and the Iceberg Spark runtime before running this ETL."
        ) from error

    spark = SparkSession.builder.appName("iceberg-business-key-replacement").getOrCreate()
    try:
        from commons.datamodel.definitions import get_table_definition

        table_name = args.target.rsplit(".", maxsplit=1)[-1]
        table_definition = get_table_definition(table_name)
        replace_business_keys(
            spark,
            spark.read.parquet(args.source),
            args.target,
            table_definition,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
