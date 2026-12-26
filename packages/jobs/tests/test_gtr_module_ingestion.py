import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from datamodel.modules.registry import get_module_definition
from jobs.catalog.catalog_management import SparkCatalog
from jobs.etls.ingestion import ingest
from pyspark.sql import SparkSession

GTR_MODULE_DEFINITION = get_module_definition("module_a1")
DECLARATION_METADATA = {
    "presentadora": "0049",
    "modulo": "A1",
    "fecha_envio": "2026-12-24",
    "envio": "7",
}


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
                value = "0" * field.length if field.field_format.startswith("9") else ""
            value = str(value)
            if len(value) > field.length:
                raise ValueError(f"{field.field_name} is too long")
            start = field.start_position - 1
            line[start : start + field.length] = value.ljust(field.length)
        record = "".join(line)
        return {
            **DECLARATION_METADATA,
            "orden_linea": orden_linea,
            "tipo_registro": record[:5],
            "registro": record[5:],
        }

    def test_dispatches_to_real_gtr_ingestor_and_parses_full_record(self):
        with tempfile.TemporaryDirectory() as directory:
            source = str(Path(directory) / "declaraciones.parquet")
            rows = [
                self._declaration_record(
                    "21",
                    {
                        "referencia_envio": "ENVIO-0001",
                        "entidad_declarante": "123456",
                        "fecha_proceso": "202612",
                        "codigo_persona_cip": "ES123456789",
                        "motivo_declaracion": "001",
                        "apellidos_razon_social": "Apellidos de prueba",
                        "nombre_persona": "Persona",
                        "balance_total": "123456789012345",
                        "fecha_datos_financieros_individuales": "20241231",
                        "nif_nie": "B12345678X",
                        "datos_mensaje": "MENSAJE-AL-FINAL",
                        "resto": "FINAL-RECORD",
                    },
                ),
                self._declaration_record("80", orden_linea=2),
            ]
            self.spark.createDataFrame(rows).write.mode("overwrite").parquet(source)
            catalog = SparkCatalog(self.spark)

            with patch.object(catalog, "write") as write:
                result = ingest(
                    source,
                    GTR_MODULE_DEFINITION,
                    namespace="analytics",
                    mode="overwrite",
                    spark=self.spark,
                    catalog=catalog,
                )

            self.assertEqual(result, {"21": 1})
            write.assert_called_once()
            self.assertEqual(write.call_args.args[:2], ("gtr21", "analytics"))
            self.assertEqual(write.call_args.kwargs["mode"], "overwrite")
            output = write.call_args.args[2]
            self.assertEqual(output.count(), 1)
            row = output.first().asDict()
            self.assertEqual(row["referencia_envio"], "ENVIO-0001")
            self.assertEqual(row["fproceso"], "202612")
            self.assertEqual(row["codigo_persona_cip"], "ES123456789")
            self.assertEqual(row["balance_total"], 123456789012345)
            self.assertEqual(row["fecha_datos_financieros_individuales"], 20241231)
            self.assertEqual(row["nif_nie"], "B12345678X")
            self.assertEqual(row["datos_mensaje"], "MENSAJE-AL-FINAL")
            self.assertEqual(row["resto"], "FINAL-RECORD")


if __name__ == "__main__":
    unittest.main()
