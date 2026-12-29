from dataclasses import replace
from typing import cast
from unittest.mock import Mock, patch

import pytest
from datamodel.modules.registry import get_module_definition
from datamodel.tables.registry import get_table_definition
from jobs.catalog.catalog_management import SparkCatalog
from jobs.etls.ingestion import ingest
from jobs.etls.ingestors.ingest_gtr_module import _cast_to_table_schema, _parse_records
from jobs.validations.engine.gtr_record_level import (
    _all_predicates,
    split_gtr_record_level,
)

MODULE = get_module_definition("module_a1")
DECLARATIONS = "tmp/20261224/GTR/Modulo_A1/declaraciones.csv"
DETAIL_FIELDS = tuple(field for field in MODULE.fields if field.record_type == "21")


def _write_declarations_parquet(read_fixture, tmp_path):
    source = tmp_path / "declaraciones.parquet"
    read_fixture(DECLARATIONS).write.parquet(str(source))
    return str(source)


def test_many_checks_fit_spark_connect_protobuf_depth_limit():
    from pyspark.sql.connect import functions as CF
    from pyspark.sql.connect.client.core import SparkConnectClient
    from pyspark.sql.connect.column import Column as ConnectColumn

    predicate = _all_predicates(
        [CF.col(f"field_{index}") == "valid" for index in range(100)]
    )
    connect_predicate = cast(ConnectColumn, predicate)
    client = cast(SparkConnectClient, Mock(spec=SparkConnectClient))
    assert connect_predicate.to_plan(client).SerializeToString()


def test_ingests_fixture_declarations_to_expected_raw_table(
    spark, read_fixture, assert_frames_equal, tmp_path
):
    catalog = SparkCatalog(spark)
    with patch.object(catalog, "write") as write:
        counts = ingest(
            _write_declarations_parquet(read_fixture, tmp_path),
            MODULE,
            namespace="analytics",
            mode="append",
            spark=spark,
            catalog=catalog,
        )

    assert counts == {"21": 20}
    write.assert_called_once()
    assert write.call_args.args[:2] == ("gtr21", "analytics")
    assert write.call_args.kwargs == {"mode": "append"}
    assert_frames_equal(write.call_args.args[2], read_fixture("raw/gtr21.csv"))


def test_parses_full_record_and_preserves_blank_as_null(
    spark, read_fixture, replace_declaration_fields
):
    declarations = read_fixture(DECLARATIONS)
    base = declarations.where("tipo_registro = '21'").orderBy("orden_linea").first()
    first = replace_declaration_fields(
        base,
        MODULE,
        referencia_envio="ENVIO-0001",
        entidad_declarante="1234",
        codigo_persona_cip="ES123456789",
        domicilio_informado="S",
        balance_total="123456789012345",
        fecha_datos_financieros_individuales="20241231",
        nif_nie="B12345678X",
        datos_mensaje="MENSAJE-AL-FINAL",
        resto="FINAL-RECORD",
    )
    second = replace_declaration_fields(
        base, MODULE, referencia_envio="ENVIO-0002", domicilio_informado=" "
    )
    output = _cast_to_table_schema(
        _parse_records(
            spark.createDataFrame([first, second], declarations.schema),
            DETAIL_FIELDS,
            "21",
        ),
        get_table_definition("gtr21"),
    )
    rows = {row.referencia_envio: row.asDict() for row in output.collect()}
    assert len(rows) == 2
    row = rows["ENVIO-0001"]
    assert row["entidad_declarante"] == "1234"
    assert row["fproceso"] == "202612"
    assert row["codigo_persona_cip"] == "ES123456789"
    assert row["domicilio_informado"] == "S"
    assert row["balance_total"] == 123456789012345
    assert row["fecha_datos_financieros_individuales"] == 20241231
    assert row["nif_nie"] == "B12345678X"
    assert row["datos_mensaje"] == "MENSAJE-AL-FINAL"
    assert row["resto"] == "FINAL-RECORD"
    assert rows["ENVIO-0002"]["domicilio_informado"] is None


def test_ingestion_drops_invalid_fixture_records(
    spark, read_fixture, assert_frames_equal, replace_declaration_fields, tmp_path
):
    declarations = read_fixture(DECLARATIONS)
    base = declarations.where("tipo_registro = '21'").first()
    invalid = [
        replace_declaration_fields(base, MODULE, **values)
        for values in (
            {"domicilio_informado": " "},
            {"domicilio_informado": "X"},
            {"motivo_declaracion": "BAD"},
            {"fecha_nacimiento": "not-date"},
        )
    ]
    source = str(tmp_path / "with-invalid.parquet")
    declarations.unionByName(
        spark.createDataFrame(invalid, declarations.schema)
    ).write.parquet(source)
    catalog = SparkCatalog(spark)
    with patch.object(catalog, "write") as write:
        assert ingest(source, MODULE, spark=spark, catalog=catalog) == {"21": 20}

    write.assert_called_once()
    assert_frames_equal(write.call_args.args[2], read_fixture("raw/gtr21.csv"))


def test_source_validation_rejects_bad_shape_reserved_and_masked_defaults(
    spark, read_fixture, replace_declaration_fields
):
    declarations = read_fixture(DECLARATIONS)
    good = declarations.where("tipo_registro = '21'").first().asDict()
    records = [
        good,
        {**good, "registro": good["registro"][:-1]},
        replace_declaration_fields(good, MODULE, reservado_6="X"),
        replace_declaration_fields(good, MODULE, sector_institucional="   "),
        {**good, "registro": None},
    ]
    for index, row in enumerate(records, 1):
        row["orden_linea"] = index
    valid, invalid = split_gtr_record_level(
        spark.createDataFrame(records, declarations.schema), DETAIL_FIELDS, "21"
    )

    assert [row.orden_linea for row in valid.collect()] == [1]
    violations = {
        row.orden_linea: row.validaciones_incumplidas for row in invalid.collect()
    }
    assert set(violations) == {2, 3, 4, 5}
    assert "GTR21_LENGTH" in violations[2]
    assert "GTR21_RESERVED_reservado_6" in violations[3]
    assert "GTR21_REQUIRED_sector_institucional" in violations[4]
    assert "GTR21_LENGTH" in violations[5]


def test_respects_raw_table_mapping(spark, read_fixture, assert_frames_equal, tmp_path):
    module = replace(MODULE, raw_tables={"21": "custom_people"})
    catalog = SparkCatalog(spark)
    with (
        patch(
            "jobs.etls.ingestors.ingest_gtr_module.get_table_definition",
            return_value=get_table_definition("gtr21"),
        ) as get_definition,
        patch.object(catalog, "write") as write,
    ):
        counts = ingest(
            _write_declarations_parquet(read_fixture, tmp_path),
            module,
            spark=spark,
            catalog=catalog,
        )

    assert counts == {"21": 20}
    get_definition.assert_called_once_with("custom_people")
    write.assert_called_once()
    assert write.call_args.args[:2] == ("custom_people", "raw")
    assert_frames_equal(write.call_args.args[2], read_fixture("raw/gtr21.csv"))


def test_rejects_missing_required_columns(spark, read_fixture, tmp_path):
    source = str(tmp_path / "missing-columns.parquet")
    read_fixture(DECLARATIONS).drop("referencia_envio").write.parquet(source)

    with pytest.raises(ValueError, match="missing required columns: referencia_envio"):
        ingest(source, MODULE, spark=spark)
