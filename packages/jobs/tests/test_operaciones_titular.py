from datetime import UTC, datetime
from unittest.mock import Mock, patch

import pytest
from datamodel.modules.registry import get_module_definition
from jobs.consolidation.contracts import ConsolidationContext
from jobs.consolidation.plugins.operaciones_titular import (
    OperacionesTitularPlugin,
    build_operaciones_titular_dataframe,
)
from pyspark.sql import functions as F

KEYS = ["fproceso", "entidad", "codigo_operacion"]
TIMESTAMP = datetime(2026, 12, 24, tzinfo=UTC)


@pytest.fixture
def raw_tables(read_fixture):
    return {
        record: read_fixture(f"raw/{record.lower()}.parquet")
        for record in ("DI001", "DI002", "DI003")
    }


def test_transforms_raw_fixtures_to_expected_exposed_rows(
    read_fixture, raw_tables, assert_frames_equal
):
    with patch(
        "jobs.consolidation.plugins.operaciones_titular.F.current_timestamp",
        return_value=F.lit(TIMESTAMP),
    ):
        actual = build_operaciones_titular_dataframe(
            raw_tables["DI001"], raw_tables["DI002"], raw_tables["DI003"]
        )

    assert_frames_equal(actual, read_fixture("exposed/operaciones_titular.parquet"))


@pytest.mark.parametrize("reject_operation", [False, True])
def test_plugin_filters_failed_operations_and_keeps_replacement_keys(
    spark, read_fixture, raw_tables, assert_frames_equal, reject_operation
):
    context = Mock(spec=ConsolidationContext)
    context.spark = spark
    context.module = get_module_definition("module_i")
    context.file_date = "20261224"
    context.source.side_effect = raw_tables.__getitem__
    expected = read_fixture("exposed/operaciones_titular.parquet")
    operation_keys = (
        raw_tables["DI001"]
        .select(
            F.col("proceso").alias("fproceso"),
            F.col("codigo_entidad").alias("entidad"),
            "codigo_operacion",
        )
        .distinct()
    )
    failures = (
        operation_keys.orderBy(*KEYS).limit(1)
        if reject_operation
        else operation_keys.limit(0)
    )

    with (
        patch(
            "jobs.consolidation.plugins.operaciones_titular.run_formulas"
        ) as validate,
        patch(
            "jobs.consolidation.plugins.operaciones_titular._load_module_validation_failures",
            return_value=failures,
        ) as load_failures,
        patch(
            "jobs.consolidation.plugins.operaciones_titular.F.current_timestamp",
            return_value=F.lit(TIMESTAMP),
        ),
    ):
        result = OperacionesTitularPlugin().build(context)

    assert [call.args[0] for call in context.source.call_args_list] == [
        "DI001",
        "DI002",
        "DI003",
    ]
    validate.assert_called_once()
    assert validate.call_args.kwargs["source_overrides"] == {
        ("raw", record.lower()): dataframe for record, dataframe in raw_tables.items()
    }
    load_failures.assert_called_once_with(spark, "20261224", context.module)
    if reject_operation:
        expected = expected.join(failures, KEYS, "left_anti")
    assert_frames_equal(result.rows, expected, ignore_column_order=True)
    assert_frames_equal(result.replace_keys, operation_keys)
