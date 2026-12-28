from collections import defaultdict
from unittest.mock import patch

import pytest
from jobs.etls.reports import (
    _AMOUNT_COLUMNS,
    _RISK_KEYS,
    build_report_dataframe,
    generate_report,
    report_output_path,
)
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

PERIOD = 202612
HOLDER = "ES00000001V"


@pytest.fixture
def operations(read_fixture):
    return read_fixture("exposed/operaciones_titular.parquet")


def _expected_aggregated(spark, operations):
    """Use Python sums as an independent oracle, not the report transform."""
    keys = ["fproceso", "codigo_titular", *_RISK_KEYS]
    totals = defaultdict(lambda: [0] * len(_AMOUNT_COLUMNS))
    for row in operations.collect():
        if row.fproceso == PERIOD and row.codigo_titular == HOLDER:
            amounts = totals[tuple(row[column] for column in keys)]
            for index, column in enumerate(_AMOUNT_COLUMNS):
                amounts[index] += row[column]
    columns = [*keys, *_AMOUNT_COLUMNS]
    schema = StructType([operations.schema[column] for column in columns])
    return spark.createDataFrame(
        [(*key, *amounts) for key, amounts in totals.items()], schema
    )


def test_detailed_report_filters_fixture_by_holder_and_period(
    operations, assert_frames_equal
):
    # A second period for the same holder must not leak into the report.
    other_period = operations.withColumn("fproceso", F.lit(202611))
    actual = build_report_dataframe(
        operations.unionByName(other_period), PERIOD, HOLDER, "detailed"
    )
    expected = operations.where(F.col("codigo_titular") == HOLDER)

    assert_frames_equal(actual, expected)


def test_aggregated_report_sums_fixture_amounts_across_operations(
    spark, operations, assert_frames_equal
):
    # Reuse fixture dimensions with a different operation to exercise summation.
    extra_operation = operations.where(F.col("codigo_titular") == HOLDER).withColumn(
        "codigo_operacion", F.lit("ADDITIONAL-OPERATION")
    )
    source = operations.unionByName(extra_operation).unionByName(
        operations.withColumn("fproceso", F.lit(202611))
    )

    actual = build_report_dataframe(source, PERIOD, HOLDER, "aggregated")

    assert_frames_equal(actual, _expected_aggregated(spark, source))


@pytest.mark.parametrize("report_type", ["detailed", "aggregated"])
def test_unknown_holder_has_no_report_rows(operations, report_type):
    assert build_report_dataframe(
        operations, PERIOD, "UNKNOWN-HOLDER", report_type
    ).isEmpty()


def test_invalid_report_type_is_rejected(operations):
    with pytest.raises(ValueError, match="report_type"):
        build_report_dataframe(operations, PERIOD, HOLDER, "summary")


def test_output_path_uses_bucket_and_holder_period_filename():
    assert report_output_path(202603, "H123", "aggregated", bucket="test-bucket") == (
        "s3a://test-bucket/staging/reports/H123-202603-aggregated.report.parquet"
    )


@pytest.mark.parametrize("report_type", ["detailed", "aggregated"])
def test_generate_report_reads_exposed_fixture_and_writes_local_parquet(
    spark, operations, assert_frames_equal, tmp_path, report_type
):
    destination = str(tmp_path / "holder.report.parquet")
    with patch.object(spark, "table", return_value=operations) as table:
        result = generate_report(
            PERIOD, HOLDER, report_type, output_path=destination, spark=spark
        )

    assert result == destination
    table.assert_called_once_with("`iceberg_catalog`.`exposed`.`operaciones_titular`")
    expected = (
        operations.where(F.col("codigo_titular") == HOLDER)
        if report_type == "detailed"
        else _expected_aggregated(spark, operations)
    )
    assert_frames_equal(spark.read.parquet(destination), expected)
