import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from typing import cast
from unittest.mock import Mock, patch

from datamodel.modules.registry import get_module_definition
from datamodel.tables.registry import get_table_definition
from jobs.catalog.catalog_management import SparkCatalog
from jobs.etls.ingestion import ingest
from jobs.etls.ingestors.ingest_gtr_module import _cast_to_table_schema, _parse_records
from jobs.validations.engine.gtr_record_level import (
    _all_predicates,
    split_gtr_record_level,
)
from pyspark.sql import SparkSession

GTR_MODULE_DEFINITION = get_module_definition("module_a1")
DECLARATION_METADATA = {
    "presentadora": "0049",
    "modulo": "A1",
    "fecha_envio": "2026-12-24",
    "envio": "7",
}
DETAIL_FIELDS = tuple(
    field for field in GTR_MODULE_DEFINITION.fields if field.record_type == "21"
)


class GtrConnectPredicateTests(unittest.TestCase):
    def test_many_checks_fit_spark_connect_protobuf_depth_limit(self):
        from pyspark.sql.connect import functions as CF
        from pyspark.sql.connect.client.core import SparkConnectClient
        from pyspark.sql.connect.column import Column as ConnectColumn

        predicate = _all_predicates(
            [CF.col(f"field_{index}") == "valid" for index in range(100)]
        )
        # Building this protobuf fails for a left-nested chain of 100 ANDs,
        # even though the same expression works in classic/local Spark.
        connect_predicate = cast(ConnectColumn, predicate)
        client = cast(SparkConnectClient, Mock(spec=SparkConnectClient))
        self.assertTrue(connect_predicate.to_plan(client).SerializeToString())


class GtrModuleIngestionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("gtr-module-ingestion-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @staticmethod
    def _declaration_record(record_type, values=None, orden_linea=1):
        values = {"tipo_registro": record_type, **(values or {})}
        line = [" "] * 700
        for field in GTR_MODULE_DEFINITION.fields:
            if field.record_type != record_type:
                continue
            value = values.get(field.field_name)
            if value is None:
                if field.field_name == "fecha_proceso":
                    value = "202612"
                elif field.field_name == "codigo_persona_cip":
                    value = "ES00000001A"
                elif field.domain_expr == "EMPTY":
                    value = ""
                elif field.fixed_value is not None:
                    value = field.fixed_value
                elif field.domain:
                    value = field.domain[0].code
                elif field.field_format.startswith("9"):
                    value = "0" * field.length
                else:
                    value = field.field_name[: field.length]
            value = str(value)
            if len(value) > field.length:
                raise ValueError(f"{field.field_name} is too long")
            start = field.start_position - 1
            line[start : start + field.length] = value.ljust(field.length)
        record = "".join(line)
        return {
            **DECLARATION_METADATA,
            "orden_linea": orden_linea,
            "tipo_registro": record[:2],
            "referencia_envio": record[2:12],
            "entidad_declarante": record[12:16],
            "registro": record[16:],
        }

    def test_parses_full_record_and_preserves_blank_as_null(self):
        with tempfile.TemporaryDirectory() as directory:
            source = str(Path(directory) / "declaraciones.parquet")
            rows = [
                self._declaration_record(
                    "21",
                    {
                        "referencia_envio": "ENVIO-0001",
                        "entidad_declarante": "1234",
                        "fecha_proceso": "202612",
                        "codigo_persona_cip": "ES123456789",
                        "motivo_declaracion": "001",
                        "apellidos_razon_social": "Apellidos de prueba",
                        "nombre_persona": "Persona",
                        "domicilio_informado": "S",
                        "balance_total": "123456789012345",
                        "fecha_datos_financieros_individuales": "20241231",
                        "nif_nie": "B12345678X",
                        "datos_mensaje": "MENSAJE-AL-FINAL",
                        "resto": "FINAL-RECORD",
                    },
                ),
                self._declaration_record(
                    "21",
                    {
                        "referencia_envio": "ENVIO-0002",
                        "entidad_declarante": "1234",
                        "domicilio_informado": " ",
                    },
                    orden_linea=2,
                ),
                self._declaration_record("80", orden_linea=3),
            ]
            self.spark.createDataFrame(rows).write.mode("overwrite").parquet(source)
            output = _cast_to_table_schema(
                _parse_records(
                    self.spark.read.parquet(source).where("tipo_registro = '21'"),
                    DETAIL_FIELDS,
                    "21",
                ),
                get_table_definition("gtr21"),
            )
            rows = {row["referencia_envio"]: row.asDict() for row in output.collect()}
            self.assertEqual(len(rows), 2)
            row = rows["ENVIO-0001"]
            self.assertEqual(row["referencia_envio"], "ENVIO-0001")
            self.assertEqual(row["fproceso"], "202612")
            self.assertEqual(row["codigo_persona_cip"], "ES123456789")
            self.assertEqual(row["domicilio_informado"], "S")
            self.assertEqual(row["balance_total"], 123456789012345)
            self.assertEqual(row["fecha_datos_financieros_individuales"], 20241231)
            self.assertEqual(row["nif_nie"], "B12345678X")
            self.assertEqual(row["datos_mensaje"], "MENSAJE-AL-FINAL")
            self.assertEqual(row["resto"], "FINAL-RECORD")
            self.assertIsNone(rows["ENVIO-0002"]["domicilio_informado"])

    def test_dispatches_and_writes_only_record_level_valid_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            source = str(Path(directory) / "declaraciones.parquet")
            rows = [
                self._declaration_record(
                    "21", {"domicilio_informado": "S"}, orden_linea=1
                ),
                self._declaration_record(
                    "21",
                    {"domicilio_informado": "N", "codigo_persona_cip": "ES00000002A"},
                    orden_linea=2,
                ),
                self._declaration_record(
                    "21", {"domicilio_informado": " "}, orden_linea=3
                ),
                self._declaration_record(
                    "21", {"domicilio_informado": "X"}, orden_linea=4
                ),
                self._declaration_record(
                    "21", {"motivo_declaracion": "BAD"}, orden_linea=5
                ),
                self._declaration_record(
                    "21", {"fecha_nacimiento": "not-date"}, orden_linea=6
                ),
                self._declaration_record("80", orden_linea=7),
            ]
            self.spark.createDataFrame(rows).write.parquet(source)
            catalog = SparkCatalog(self.spark)
            with patch.object(catalog, "write") as write:
                counts = ingest(
                    source,
                    GTR_MODULE_DEFINITION,
                    namespace="analytics",
                    mode="append",
                    spark=self.spark,
                    catalog=catalog,
                )
                output = write.call_args.args[2]
                actual = output.select("domicilio_informado").collect()
            self.assertEqual(counts, {"21": 2})
            write.assert_called_once()
            self.assertEqual(write.call_args.args[:2], ("gtr21", "analytics"))
            self.assertEqual(write.call_args.kwargs["mode"], "append")
            self.assertEqual({row[0] for row in actual}, {"S", "N"})
            self.assertNotIn("validaciones_incumplidas", output.columns)
            self.assertNotIn("orden_linea", output.columns)

    def test_source_validation_rejects_bad_shape_reserved_and_masked_defaults(self):
        good = self._declaration_record("21")
        short = {**good, "registro": good["registro"][:-1], "orden_linea": 2}
        reserved = self._declaration_record("21", {"reservado_4": "BAD"}, orden_linea=3)
        masked = self._declaration_record(
            "21", {"sector_institucional": "   "}, orden_linea=4
        )
        null_record = {**good, "registro": None, "orden_linea": 5}
        valid, invalid = split_gtr_record_level(
            self.spark.createDataFrame([good, short, reserved, masked, null_record]),
            DETAIL_FIELDS,
            "21",
        )
        self.assertEqual([row.orden_linea for row in valid.collect()], [1])
        violations = {
            row.orden_linea: row.validaciones_incumplidas for row in invalid.collect()
        }
        self.assertIn("GTR21_LENGTH", violations[2])
        self.assertIn("GTR21_RESERVED_reservado_4", violations[3])
        self.assertIn("GTR21_REQUIRED_sector_institucional", violations[4])
        self.assertIn("GTR21_LENGTH", violations[5])

    def test_writes_to_raw_table_declared_in_module_metadata(self):
        module = replace(GTR_MODULE_DEFINITION, raw_tables={"21": "custom_people"})
        with tempfile.TemporaryDirectory() as directory:
            source = str(Path(directory) / "declaraciones.parquet")
            self.spark.createDataFrame([self._declaration_record("21")]).write.parquet(
                source
            )
            catalog = SparkCatalog(self.spark)
            with (
                patch(
                    "jobs.etls.ingestors.ingest_gtr_module.get_table_definition",
                    return_value=get_table_definition("gtr21"),
                ) as get_definition,
                patch.object(catalog, "write") as write,
            ):
                counts = ingest(source, module, spark=self.spark, catalog=catalog)

            self.assertEqual(counts, {"21": 1})
            get_definition.assert_called_once_with("custom_people")
            write.assert_called_once()
            self.assertEqual(write.call_args.args[:2], ("custom_people", "raw"))


if __name__ == "__main__":
    unittest.main()
