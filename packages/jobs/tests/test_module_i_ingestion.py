import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from datamodel.files.crg.module_i import MODULE_I_FIELDS
from datamodel.registry import get_table_definition
from jobs.catalog.catalog_management import SparkCatalog
from jobs.ingestion import ingest_module_i
from jobs.ingestion.module_i import _spark_read_path
from pyspark.sql import SparkSession


class ModuleIIngestionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("module-i-ingestion-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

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

    def test_s3_source_uses_hadoop_s3a_scheme(self):
        self.assertEqual(
            _spark_read_path("s3://lakehouse/staging/module_i.txt"),
            "s3a://lakehouse/staging/module_i.txt",
        )
        self.assertEqual(
            _spark_read_path("s3a://lakehouse/staging/module_i.txt"),
            "s3a://lakehouse/staging/module_i.txt",
        )

    def _module_i_file(self, directory):
        header = self._record(
            "DI000",
            {
                "tipo_declaracion": "A",
                "fecha_referencia": "20260331",
                "numero_referencia": "01",
                "proceso": "202603",
                "codigo_entidad": "1234",
                "nombre_entidad": "Entidad de prueba",
            },
        )
        records = [header]
        for record_type in ("DI001", "DI002", "DI003"):
            values = {
                "tipo_declaracion": "A",
                "codigo_operacion": "OPERACION-1",
            }
            if record_type in ("DI002", "DI003"):
                values["codigo_titular_riesgo"] = "00000000001"
            records.append(self._record(record_type, values))
        records.append(self._record("ZI990"))
        path = Path(directory) / "module_i.txt"
        path.write_text("\n".join(records) + "\n", encoding="utf-8")
        return path

    def test_ingests_detail_records_and_validates_trailer(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self._module_i_file(directory)
            catalog = SparkCatalog(self.spark)
            with (
                patch.object(catalog, "write") as write,
                patch(
                    "jobs.ingestion.module_i.get_table_definition",
                    wraps=get_table_definition,
                ) as get_definition,
            ):
                counts = ingest_module_i(
                    str(source),
                    namespace="analytics",
                    mode="overwrite",
                    catalog=catalog,
                )

            self.assertEqual(
                counts,
                {"DI001": 1, "DI002": 1, "DI003": 1},
            )
            self.assertEqual(
                [call.args[0] for call in write.call_args_list],
                ["DI001", "DI002", "DI003"],
            )
            self.assertEqual(
                [call.args[0] for call in get_definition.call_args_list],
                ["DI001", "DI002", "DI003"],
            )
            for call in write.call_args_list:
                self.assertEqual(call.args[1], "analytics")
                self.assertEqual(call.kwargs["mode"], "overwrite")
                self.assertEqual(call.args[2].count(), 1)

            written = {
                call.args[0]: call.args[2].first().asDict()
                for call in write.call_args_list
            }
            self.assertEqual(written["DI002"]["codigo_entidad"], "1234")
            self.assertEqual(written["DI002"]["proceso"], 202603)
            self.assertEqual(
                written["DI002"]["codigo_titular_riesgo"], "00000000001"
            )
            self.assertEqual(written["DI001"]["fecha_referencia"], 20260331)

    def test_rejects_unrecognized_or_wrong_length_lines(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "invalid.txt"
            source.write_text("DI000\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "recognized 500-character"):
                ingest_module_i(str(source), spark=self.spark)

    def test_requires_one_header_and_trailer(self):
        with tempfile.TemporaryDirectory() as directory:
            header = self._record("DI000", {"codigo_entidad": "1234"})
            trailer = self._record("ZI990")
            for filename, records in (
                ("missing-trailer.txt", [header]),
                ("duplicate-trailer.txt", [header, trailer, trailer]),
            ):
                with self.subTest(filename=filename):
                    source = Path(directory) / filename
                    source.write_text("\n".join(records) + "\n", encoding="utf-8")
                    with self.assertRaisesRegex(
                        ValueError, "exactly one ZI990 trailer"
                    ):
                        ingest_module_i(str(source), spark=self.spark)


if __name__ == "__main__":
    unittest.main()
