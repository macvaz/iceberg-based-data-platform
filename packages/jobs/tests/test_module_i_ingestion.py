import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from datamodel.modules.registry import get_module_definition
from datamodel.tables.registry import get_table_definition
from jobs.catalog.catalog_management import SparkCatalog
from jobs.etls.ingestors.ingest_crg_module import _spark_read_path, ingest_module
from pyspark.sql import SparkSession

MODULE_I_DEFINITION = get_module_definition("module_i")
MODULE_I_FIELDS = MODULE_I_DEFINITION.fields
DECLARATION_KEYS = {
    "presentadora": "0049",
    "modulo": "I",
    "fecha_envio": "2026-12-24",
    "envio": "7",
}


class ModuleIIngestionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("module-i-ingestion-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @staticmethod
    def _record(record_type, values=None):
        values = {"tipo_registro": record_type, **(values or {})}
        line = [" "] * 500
        for field in MODULE_I_FIELDS:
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
        return "".join(line)

    @classmethod
    def _parquet_record(cls, record_type, values=None, orden_linea=1):
        line = cls._record(record_type, values)
        return {
            **DECLARATION_KEYS,
            "orden_linea": orden_linea,
            "tipo_registro": record_type,
            "registro": line[5:],
        }

    def _write_declarations(self, directory):
        rows = [self._parquet_record("DI000", {
            "tipo_declaracion": "A",
            "fecha_referencia": "20260331",
            "numero_referencia": "01",
            "proceso": "202603",
            "codigo_entidad": "1234",
            "nombre_entidad": "Entidad de prueba",
        })]
        for line_number, record_type in enumerate(("DI001", "DI002", "DI003"), 2):
            values = {
                "tipo_declaracion": "A",
                "codigo_operacion": "OPERACION-1",
            }
            if record_type == "DI001":
                values.update(
                    {
                        "tipo_producto": "V19",
                        "moneda": "EUR",
                        "plazo_residual": "L08",
                        "tipo_garantia_real": "G13",
                        "cobertura_garantia_real": "E14",
                        "tipo_garantia_personal": "G01",
                        "cobertura_garantia_personal": "E15",
                        "situacion_operacion": "I16",
                    }
                )
            else:
                values.update(
                    {
                        "codigo_titular_riesgo": "ES12345678A",
                        "tipo_intervencion": "T11",
                    }
                )
            rows.append(
                self._parquet_record(
                    record_type, values, orden_linea=line_number
                )
            )
        rows.append(self._parquet_record("ZI990", orden_linea=5))
        path = Path(directory) / "declaraciones.parquet"
        self.spark.createDataFrame(rows).write.mode("overwrite").parquet(str(path))
        return str(path)

    def test_s3_source_uses_hadoop_s3a_scheme(self):
        self.assertEqual(
            _spark_read_path("s3://lakehouse/staging/declaraciones.parquet"),
            "s3a://lakehouse/staging/declaraciones.parquet",
        )
        self.assertEqual(
            _spark_read_path("s3a://lakehouse/staging/declaraciones.parquet"),
            "s3a://lakehouse/staging/declaraciones.parquet",
        )

    def test_ingests_ordered_declarations_and_attaches_header_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self._write_declarations(directory)
            catalog = SparkCatalog(self.spark)
            with patch.object(catalog, "write") as write:
                counts = ingest_module(
                    source,
                    MODULE_I_DEFINITION,
                    namespace="analytics",
                    mode="overwrite",
                    spark=self.spark,
                    catalog=catalog,
                )

            self.assertEqual(counts, {"DI001": 1, "DI002": 1, "DI003": 1})
            self.assertEqual(
                [call.args[0] for call in write.call_args_list],
                ["di001", "di002", "di003"],
            )
            for call in write.call_args_list:
                self.assertEqual(call.args[1], "analytics")
                self.assertEqual(call.kwargs["mode"], "overwrite")
                self.assertEqual(call.args[2].count(), 1)
                self.assertNotIn("validaciones_incumplidas", call.args[2].columns)

            written = {
                call.args[0]: call.args[2].first().asDict()
                for call in write.call_args_list
            }
            self.assertEqual(written["di002"]["codigo_entidad"], "1234")
            self.assertEqual(written["di002"]["proceso"], 202603)
            self.assertEqual(
                written["di002"]["codigo_titular_riesgo"], "ES12345678A"
            )
            self.assertEqual(written["di001"]["fecha_referencia"], 20260331)
            self.assertEqual(written["di001"]["numero_referencia"], 1)
            self.assertEqual(written["di001"]["tipo_declaracion"], "A")
            self.assertEqual(written["di001"]["reservado_corr"], " " * 11)
            for table in ("di001", "di002", "di003"):
                self.assertEqual(written[table]["reservado_notif"], " " * 75)
            for table in ("di002", "di003"):
                self.assertEqual(written[table]["reservado"], " " * 286)

    def test_record_level_invalid_details_are_not_written(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self._write_declarations(directory)
            declarations = self.spark.read.parquet(source)
            invalid = self.spark.createDataFrame(
                [
                    self._parquet_record(
                        "DI001",
                        {
                            "tipo_declaracion": "A",
                            "codigo_operacion": "BAD-OPERATION",
                            "tipo_producto": "BAD",
                        },
                        orden_linea=6,
                    )
                ]
            )
            invalid.unionByName(declarations).write.mode("overwrite").parquet(
                source + "-with-invalid"
            )
            catalog = SparkCatalog(self.spark)
            with patch.object(catalog, "write") as write:
                counts = ingest_module(
                    source + "-with-invalid",
                    MODULE_I_DEFINITION,
                    spark=self.spark,
                    catalog=catalog,
                )

            self.assertEqual(counts, {"DI001": 1, "DI002": 1, "DI003": 1})
            self.assertEqual(
                [call.args[0] for call in write.call_args_list],
                ["di001", "di002", "di003"],
            )
            self.assertTrue(all(call.args[2].count() == 1 for call in write.call_args_list))

    def test_writes_to_raw_tables_declared_in_module_metadata(self):
        mapping = {
            "DI001": "custom_operations",
            "DI002": "custom_direct_holders",
            "DI003": "custom_indirect_holders",
        }
        module = replace(MODULE_I_DEFINITION, raw_tables=mapping)
        definitions = {
            mapping[record_type]: get_table_definition(original_table)
            for record_type, original_table in MODULE_I_DEFINITION.raw_tables.items()
        }
        with tempfile.TemporaryDirectory() as directory:
            source = self._write_declarations(directory)
            catalog = SparkCatalog(self.spark)
            with (
                patch(
                    "jobs.etls.ingestors.ingest_crg_module.get_table_definition",
                    side_effect=definitions.__getitem__,
                ) as get_definition,
                patch.object(catalog, "write") as write,
            ):
                counts = ingest_module(
                    source, module, spark=self.spark, catalog=catalog
                )

            self.assertEqual(counts, {"DI001": 1, "DI002": 1, "DI003": 1})
            self.assertEqual(
                [call.args[0] for call in get_definition.call_args_list],
                list(mapping.values()),
            )
            self.assertEqual(
                [call.args[:2] for call in write.call_args_list],
                [(table, "raw") for table in mapping.values()],
            )

    def test_rejects_parquet_missing_required_columns(self):
        with tempfile.TemporaryDirectory() as directory:
            source = str(Path(directory) / "missing-columns.parquet")
            self.spark.createDataFrame([{"tipo_registro": "DI000"}]).write.parquet(
                source
            )
            with self.assertRaisesRegex(ValueError, "missing required columns"):
                ingest_module(source, MODULE_I_DEFINITION, spark=self.spark)


if __name__ == "__main__":
    unittest.main()
