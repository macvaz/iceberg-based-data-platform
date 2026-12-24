import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from commons.datamodel.definitions import FileField
from datamodel.modules.registry import ModuleDefinition, get_module_definition
from jobs.etls.declarations_valid import (
    _module_definitions_by_code,
    declarations_valid,
)
from pyspark.sql import SparkSession


class DeclarationsValidTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("declarations-valid-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @staticmethod
    def _header(process: str, entity: str) -> str:
        chars = [" "] * 500
        chars[16:22] = process
        chars[22:26] = entity
        return "".join(chars)

    def _write_parquet(self, directory: str, records: list[tuple]) -> str:
        source = str(Path(directory) / "declaraciones.parquet")
        frame = self.spark.createDataFrame(
            records,
            (
                "presentadora",
                "modulo",
                "fecha_envio",
                "envio",
                "orden_linea",
                "tipo_registro",
                "registro",
            ),
        )
        frame.write.mode("overwrite").parquet(source)
        return source

    def test_enriches_details_and_excludes_headers_and_footers(self):
        with tempfile.TemporaryDirectory() as directory:
            records = [
                ("0049", "I", "2026-12-24", "7", 1, "DI000", self._header("202609", "0123")[5:]),
                ("0049", "I", "2026-12-24", "7", 2, "DI001", "R" * 495),
                ("0049", "I", "2026-12-24", "7", 3, "ZI990", "T" * 495),
                ("0050", "I", "2026-12-25", "1", 1, "DI000", self._header("202610", "0456")[5:]),
                ("0050", "I", "2026-12-25", "1", 2, "DI002", "S" * 495),
            ]
            source = self._write_parquet(directory, records)
            output = str(Path(directory) / "output.parquet")

            result = declarations_valid(source, output_path=output, spark=self.spark)

            self.assertEqual(result, output)
            rows = self.spark.read.parquet(output).collect()
            self.assertEqual(len(rows), 2)
            by_entity = {row.presentadora: row for row in rows}
            self.assertEqual(by_entity["0049"].codigo_entidad, "0123")
            self.assertEqual(by_entity["0049"].fproceso, "202609")
            self.assertEqual(by_entity["0050"].codigo_entidad, "0456")
            self.assertEqual(by_entity["0050"].fproceso, "202610")
            self.assertEqual(by_entity["0049"].tipo_registro, "DI001")
            self.assertEqual(
                set(rows[0].asDict()),
                {
                    "codigo_entidad",
                    "fproceso",
                    "modulo",
                    "fecha_envio",
                    "presentadora",
                    "tipo_registro",
                    "registro",
                },
            )

    def test_parses_headers_for_multiple_module_layouts(self):
        module_i = get_module_definition("module_i")
        module_ii = ModuleDefinition(
            name="module_ii",
            fields=(
                FileField("XX000", "1", "proceso", "9(06)", 17, 6),
                FileField("XX000", "2", "codigo_entidad", "X(04)", 23, 4),
            ),
            header_record_type="XX000",
            detail_record_types=("XX001",),
            trailer_record_type="XX990",
            record_order=("XX000", "XX001", "XX990"),
        )
        with tempfile.TemporaryDirectory() as directory:
            records = [
                ("0049", "I", "2026-12-24", "7", 1, "DI000", self._header("202609", "0123")[5:]),
                ("0049", "I", "2026-12-24", "7", 2, "DI001", "R" * 495),
                ("0050", "II", "2026-12-24", "8", 1, "XX000", self._header("202610", "0456")[5:]),
                ("0050", "II", "2026-12-24", "8", 2, "XX001", "S" * 495),
            ]
            source = self._write_parquet(directory, records)
            output = str(Path(directory) / "output.parquet")

            with patch(
                "jobs.etls.declarations_valid.list_module_definitions",
                return_value=(module_i, module_ii),
            ):
                declarations_valid(source, output_path=output, spark=self.spark)

            rows = self.spark.read.parquet(output).collect()
            self.assertEqual(
                {row.presentadora: (row.codigo_entidad, row.fproceso) for row in rows},
                {"0049": ("0123", "202609"), "0050": ("0456", "202610")},
            )
            self.assertEqual(
                set(_module_definitions_by_code((module_i, module_ii))),
                {"I", "II"},
            )

    def test_rejects_file_without_header(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self._write_parquet(
                directory,
                [("0049", "I", "2026-12-24", "7", 1, "DI001", "R" * 495)],
            )

            with self.assertRaisesRegex(ValueError, "found a file with no header"):
                declarations_valid(source, spark=self.spark)

    def test_rejects_duplicate_headers_for_file_key(self):
        with tempfile.TemporaryDirectory() as directory:
            header = self._header("202609", "0123")[5:]
            source = self._write_parquet(
                directory,
                [
                    ("0049", "I", "2026-12-24", "7", 1, "DI000", header),
                    ("0049", "I", "2026-12-24", "7", 2, "DI000", header),
                ],
            )

            with self.assertRaisesRegex(ValueError, "found duplicate headers"):
                declarations_valid(source, spark=self.spark)


if __name__ == "__main__":
    unittest.main()
