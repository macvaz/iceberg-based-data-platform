from dataclasses import replace
from unittest.mock import patch

import pytest
from datamodel.modules.registry import get_module_definition
from datamodel.tables.registry import get_table_definition
from jobs.catalog.catalog_management import SparkCatalog
from jobs.etls.ingestion import ingest
from jobs.etls.ingestors.ingest_crg_module import _spark_read_path, ingest_module
from pyspark.sql import functions as F

MODULE = get_module_definition("module_i")
DECLARATIONS = "tmp/20261224/CRG/Modulo_I/declaraciones.parquet"
COUNTS = {"DI001": 10, "DI002": 10, "DI003": 10}


@pytest.mark.parametrize("scheme", ["s3", "s3a"])
def test_s3_source_uses_hadoop_scheme(scheme):
    assert _spark_read_path(f"{scheme}://lakehouse/declaraciones.parquet") == (
        "s3a://lakehouse/declaraciones.parquet"
    )


def test_ingests_fixture_declarations_to_expected_raw_tables(
    spark, fixtures_root, read_fixture, assert_frames_equal
):
    catalog = SparkCatalog(spark)
    with patch.object(catalog, "write") as write:
        counts = ingest(
            str(fixtures_root / DECLARATIONS),
            MODULE,
            namespace="analytics",
            mode="overwrite",
            spark=spark,
            catalog=catalog,
        )

    assert counts == COUNTS
    assert [call.args[0] for call in write.call_args_list] == [
        "di001",
        "di002",
        "di003",
    ]
    for call in write.call_args_list:
        table, namespace, actual = call.args
        assert namespace == "analytics"
        assert call.kwargs == {"mode": "overwrite"}
        assert_frames_equal(actual, read_fixture(f"raw/{table}.parquet"))


def test_header_metadata_is_not_taken_from_filename(
    spark, read_fixture, assert_frames_equal, replace_declaration_fields, tmp_path
):
    declarations = read_fixture(DECLARATIONS)
    header = declarations.where("tipo_registro = 'DI000'").first()
    header = replace_declaration_fields(
        header,
        MODULE,
        codigo_entidad="1234",
        proceso="202603",
        fecha_referencia="20260331",
        numero_referencia="01",
        nombre_entidad="Entidad de prueba",
    )
    changed = declarations.where("tipo_registro != 'DI000'").unionByName(
        spark.createDataFrame([header], declarations.schema)
    )
    source = str(tmp_path / "declaraciones.parquet")
    changed.write.parquet(source)
    catalog = SparkCatalog(spark)
    with patch.object(catalog, "write") as write:
        assert ingest_module(source, MODULE, spark=spark, catalog=catalog) == COUNTS

    for call in write.call_args_list:
        table, _, actual = call.args
        expected = (
            read_fixture(f"raw/{table}.parquet")
            .withColumn("codigo_entidad", F.lit("1234"))
            .withColumn("proceso", F.lit(202603))
            .withColumn("fecha_referencia", F.lit(20260331))
            .withColumn("numero_referencia", F.lit(1).cast("tinyint"))
            .withColumn("nombre_entidad", F.lit("Entidad de prueba"))
        )
        assert_frames_equal(actual, expected)


def test_invalid_fixture_detail_is_not_written(
    spark, read_fixture, assert_frames_equal, replace_declaration_fields, tmp_path
):
    declarations = read_fixture(DECLARATIONS)
    invalid = replace_declaration_fields(
        declarations.where("tipo_registro = 'DI001'").first(),
        MODULE,
        tipo_producto="BAD",
    )
    source = str(tmp_path / "with-invalid.parquet")
    declarations.unionByName(
        spark.createDataFrame([invalid], declarations.schema)
    ).write.parquet(source)
    catalog = SparkCatalog(spark)
    with patch.object(catalog, "write") as write:
        assert ingest_module(source, MODULE, spark=spark, catalog=catalog) == COUNTS

    assert write.call_count == 3
    for call in write.call_args_list:
        table, _, actual = call.args
        assert_frames_equal(actual, read_fixture(f"raw/{table}.parquet"))


def test_respects_raw_table_mapping(
    spark, fixtures_root, read_fixture, assert_frames_equal
):
    mapping = {
        "DI001": "custom_operations",
        "DI002": "custom_direct_holders",
        "DI003": "custom_indirect_holders",
    }
    originals = {
        mapping[record_type]: table for record_type, table in MODULE.raw_tables.items()
    }
    definitions = {
        target: get_table_definition(original) for target, original in originals.items()
    }
    catalog = SparkCatalog(spark)
    with (
        patch(
            "jobs.etls.ingestors.ingest_crg_module.get_table_definition",
            side_effect=definitions.__getitem__,
        ) as get_definition,
        patch.object(catalog, "write") as write,
    ):
        counts = ingest_module(
            str(fixtures_root / DECLARATIONS),
            replace(MODULE, raw_tables=mapping),
            spark=spark,
            catalog=catalog,
        )

    assert counts == COUNTS
    assert [call.args[0] for call in get_definition.call_args_list] == list(
        mapping.values()
    )
    assert [call.args[:2] for call in write.call_args_list] == [
        (table, "raw") for table in mapping.values()
    ]
    for call in write.call_args_list:
        table, _, actual = call.args
        assert_frames_equal(actual, read_fixture(f"raw/{originals[table]}.parquet"))


def test_rejects_missing_required_columns(spark, read_fixture, tmp_path):
    source = str(tmp_path / "missing-columns.parquet")
    read_fixture(DECLARATIONS).drop("orden_linea").write.parquet(source)

    with pytest.raises(ValueError, match="missing required columns: orden_linea"):
        ingest_module(source, MODULE, spark=spark)
