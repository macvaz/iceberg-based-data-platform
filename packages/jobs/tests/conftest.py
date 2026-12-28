from collections import Counter
from pathlib import Path

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def fixtures_root():
    return Path(__file__).resolve().parents[3] / "fixtures"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[1]")
        .appName("jobs-unit-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def read_fixture(spark, fixtures_root):
    def read(relative_path):
        return spark.read.parquet(str(fixtures_root / relative_path))

    return read


@pytest.fixture
def assert_frames_equal():
    def compare(actual, expected, *, ignore_column_order=False):
        # Parquet reads relax nullability; names, types and values must match.
        if ignore_column_order:
            assert set(actual.columns) == set(expected.columns)
            columns = sorted(expected.columns)
            actual, expected = actual.select(*columns), expected.select(*columns)
        assert [(field.name, field.dataType) for field in actual.schema] == [
            (field.name, field.dataType) for field in expected.schema
        ]
        # Counters preserve duplicates without depending on Spark row order.
        assert Counter(map(tuple, actual.collect())) == Counter(
            map(tuple, expected.collect())
        )

    return compare


@pytest.fixture
def replace_declaration_fields():
    """Mutate a fixture record while preserving its fixed-width layout."""

    def replace(row, module, **values):
        row = row.asDict() if hasattr(row, "asDict") else dict(row)
        is_gtr = module.application.lower() == "gtr"
        prefix = row["tipo_registro"]
        if is_gtr:
            prefix += row["referencia_envio"] + row["entidad_declarante"]
        line = prefix + row["registro"]
        fields = {
            field.field_name: field
            for field in module.fields
            if field.record_type == row["tipo_registro"]
        }
        for name, value in values.items():
            field = fields[name]
            value = str(value)
            assert len(value) <= field.length
            start = field.start_position - 1
            line = (
                line[:start] + value.ljust(field.length) + line[start + field.length :]
            )
        if is_gtr:
            row.update(
                tipo_registro=line[:2],
                referencia_envio=line[2:12],
                entidad_declarante=line[12:16],
                registro=line[16:],
            )
        else:
            row.update(tipo_registro=line[:5], registro=line[5:])
        return row

    return replace
