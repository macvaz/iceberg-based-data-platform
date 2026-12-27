import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from datamodel.files import get_file_definition
from datamodel.modules.registry import get_module_definition
from jobs.etls.prepare_declarations import (
    _default_output_path,
    _source_for_date,
    prepare_declarations,
)
from pyspark.sql import SparkSession

CRG_MODULE_DEFINITION = get_module_definition("module_i")
GTR_MODULE_DEFINITION = get_module_definition("module_a1")


class LoadFilesTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("prepare-declarations-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @staticmethod
    def _write_source(directory: Path, file_date: str, filename: str, lines: list[str]):
        source_directory = directory / file_date
        source_directory.mkdir(parents=True, exist_ok=True)
        source_file = source_directory / filename
        source_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return source_file

    @staticmethod
    def _header_register(process: str, entity: str) -> str:
        chars = [" "] * 500
        chars[16:22] = process
        chars[22:26] = entity
        return "".join(chars)[5:]

    def test_extracts_path_and_fixed_width_fields_to_parquet(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            register_type = "DI001"
            register = "R" * 495
            header = self._header_register("202609", "0123")
            matching = self._write_source(
                root,
                "20261224",
                "E0049-MODULEi-S7.txt",
                ["DI000" + header, register_type + register, "ZI990" + "T" * 495],
            )
            self._write_source(
                root, "20261223", "E0050-MODULEii-S2.txt", ["DI002" + "S" * 495]
            )
            # A path that does not satisfy the declared filename pattern is ignored.
            self._write_source(root, "20261224", "notes.txt", ["unmatched"])
            output_path = str(root / "output.parquet")

            result = prepare_declarations(
                str(root / "*" / "*.txt"),
                module_definition=CRG_MODULE_DEFINITION,
                file_date="20261224",
                output_path=output_path,
                spark=self.spark,
            )

            self.assertEqual(result, output_path)
            rows = self.spark.read.parquet(output_path).collect()
            self.assertEqual(len(rows), 3)
            row = next(row for row in rows if row.tipo_registro == register_type)
            self.assertEqual(row.presentadora, "0049")
            self.assertEqual(row.modulo, "I")
            self.assertEqual(str(row.fecha_envio), "2026-12-24")
            self.assertEqual(row.envio, "7")
            self.assertEqual(row.tipo_registro, register_type)
            self.assertEqual(row.registro, register)
            self.assertEqual(
                {
                    row.tipo_registro: row.orden_linea
                    for row in rows
                },
                {"DI000": 1, "DI001": 2, "ZI990": 3},
            )
            self.assertEqual(
                {row.tipo_registro for row in rows}, {"DI000", "DI001", "ZI990"}
            )
            self.assertTrue(matching.exists())
            invalid_rows = self.spark.read.parquet(
                str(root / "declaraciones_invalidas.parquet")
            ).collect()
            self.assertEqual(invalid_rows, [])
            self.assertFalse((root / "declarationes_validas.parquet").exists())

            prepare_declarations(
                str(root / "*" / "*.txt"),
                module_definition=CRG_MODULE_DEFINITION,
                file_date="20261224",
                output_path=output_path,
                spark=self.spark,
            )
            self.assertEqual(len(self.spark.read.parquet(output_path).collect()), 3)
            self.assertFalse((root / "declarationes_validas.parquet").exists())

    def test_writes_entity_and_module_for_unordered_declaration(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self._write_source(
                root,
                "20261224",
                "E0049-MODULEi-S7.txt",
                [
                    "DI000" + self._header_register("202609", "0123"),
                    "DI002" + "A" * 495,
                    "DI001" + "B" * 495,
                    "ZI990" + "T" * 495,
                ],
            )
            output_path = str(root / "declaraciones.parquet")

            prepare_declarations(
                str(root / "*" / "*.txt"),
                module_definition=CRG_MODULE_DEFINITION,
                file_date="20261224",
                output_path=output_path,
                spark=self.spark,
            )

            invalid_rows = self.spark.read.parquet(
                str(root / "declaraciones_invalidas.parquet")
            ).collect()
            self.assertEqual(
                [(row.entity, row.module) for row in invalid_rows], [("0049", "I")]
            )
            self.assertFalse((root / "declarationes_validas.parquet").exists())

    def test_collects_only_the_selected_module_from_mixed_source(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self._write_source(
                root,
                "20261224",
                "E0100-MODULEa1-S1.txt",
                ["00" + "A" * 698, "21" + "B" * 698, "80" + "T" * 698],
            )
            self._write_source(
                root,
                "20261224",
                "E0101-MODULEa1-S2.txt",
                ["00" + "A" * 698, "80" + "T" * 698, "21" + "B" * 698],
            )
            self._write_source(
                root,
                "20261224",
                "E0049-MODULEi-S7.txt",
                [
                    "DI000" + self._header_register("202609", "0123"),
                    "DI002" + "A" * 495,
                    "DI001" + "B" * 495,
                    "ZI990" + "T" * 495,
                ],
            )

            prepare_declarations(
                str(root / "*" / "*.txt"),
                module_definition=CRG_MODULE_DEFINITION,
                file_date="20261224",
                output_path=str(root / "declaraciones.parquet"),
                spark=self.spark,
            )

            invalid_rows = self.spark.read.parquet(
                str(root / "declaraciones_invalidas.parquet")
            ).collect()
            self.assertEqual(
                {(row.entity, row.module) for row in invalid_rows},
                {("0049", "I")},
            )
            rows = self.spark.read.parquet(
                str(root / "declaraciones.parquet")
            ).collect()
            self.assertEqual({row.modulo for row in rows}, {"I"})
            self.assertEqual(
                {row.presentadora for row in rows},
                {"0049"},
            )

    def test_prepares_gtr_declarations_with_gtr_schema_and_staging_layout(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            payload = "R" * 684
            self._write_source(
                root,
                "20261224",
                "E0100-MODULEa1-S1.txt",
                ["21" + " " * 14 + payload],
            )
            output_path = str(root / "gtr-declarations.parquet")

            with patch(
                "jobs.etls.prepare_declarations._default_output_path",
                return_value=output_path,
            ) as default_output:
                result = prepare_declarations(
                    str(root / "*" / "*.txt"),
                    module_definition=GTR_MODULE_DEFINITION,
                    file_date="20261224",
                    spark=self.spark,
                )

            self.assertEqual(result, output_path)
            default_output.assert_called_once_with(
                "20261224",
                get_file_definition("gtr", "declaraciones.parquet"),
                GTR_MODULE_DEFINITION,
            )
            rows = self.spark.read.parquet(output_path).collect()
            self.assertEqual(
                [(row.presentadora, row.modulo, row.tipo_registro, row.registro)
                 for row in rows],
                [("0100", "A1", "21", payload)],
            )
            self.assertEqual(
                self.spark.read.parquet(
                    str(root / "declaraciones_invalidas.parquet")
                ).collect(),
                [],
            )

    def test_gtr_collection_ignores_other_module_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self._write_source(
                root,
                "20261224",
                "E0100-MODULEa1-S1.txt",
                ["21" + " " * 14 + "A" * 684],
            )
            self._write_source(
                root,
                "20261224",
                "E0101-MODULEi-S2.txt",
                ["DI001" + "I" * 495],
            )
            output_path = str(root / "gtr-declarations.parquet")

            prepare_declarations(
                str(root / "*" / "*.txt"),
                module_definition=GTR_MODULE_DEFINITION,
                file_date="20261224",
                output_path=output_path,
                spark=self.spark,
            )

            rows = self.spark.read.parquet(output_path).collect()
            self.assertEqual(
                [(row.presentadora, row.modulo, row.tipo_registro, row.registro)
                 for row in rows],
                [("0100", "A1", "21", "A" * 684)],
            )

    def test_gtr_default_output_uses_application_and_module_staging_directories(self):
        with patch.dict("os.environ", {"ICEBERG_CATALOG_BUCKET": "test-bucket"}):
            output_path = _default_output_path(
                "20261224",
                get_file_definition("gtr", "declaraciones.parquet"),
                GTR_MODULE_DEFINITION,
            )

        self.assertEqual(
            output_path,
            "s3a://test-bucket/staging/temp/20261224/GTR/Modulo_A1/declaraciones.parquet",
        )

    def test_date_narrows_source_prefix_but_preserves_explicit_globs(self):
        self.assertEqual(
            _source_for_date("s3://lakehouse/staging/input/", "20260910"),
            "s3://lakehouse/staging/input/20260910",
        )
        self.assertEqual(
            _source_for_date("s3://lakehouse/staging/input/20260910/", "20260910"),
            "s3://lakehouse/staging/input/20260910/",
        )
        self.assertEqual(
            _source_for_date("/tmp/input/*/*.txt", "20260910"),
            "/tmp/input/*/*.txt",
        )

    def test_raises_when_no_sources_match_the_declared_path(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_source(
                directory=Path(directory),
                file_date="20261224",
                filename="notes.txt",
                lines=["not a declaration file"],
            )

            with self.assertRaisesRegex(FileNotFoundError, "No source files match"):
                prepare_declarations(
                    directory,
                    module_definition=CRG_MODULE_DEFINITION,
                    file_date="20261224",
                    spark=self.spark,
                )

    def test_default_output_is_written_under_matching_date_folder(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self._write_source(
                root,
                "20261224",
                "E0049-MODULEi-S7.txt",
                [
                    "DI000" + self._header_register("202609", "0123"),
                    "DI001" + "R" * 495,
                ],
            )
            output_path = str(
                root
                / "staging"
                / "temp"
                / "20261224"
                / "CRG"
                / "Modulo_I"
                / "declaraciones.parquet"
            )

            with patch(
                "jobs.etls.prepare_declarations._default_output_path",
                return_value=output_path,
            ) as default_output:
                result = prepare_declarations(
                    str(root / "*" / "*.txt"),
                    module_definition=CRG_MODULE_DEFINITION,
                    file_date="20261224",
                    spark=self.spark,
                )

            self.assertEqual(result, output_path)
            default_output.assert_called_once()
            self.assertEqual(default_output.call_args.args[0], "20261224")
            self.assertTrue((Path(output_path) / "_SUCCESS").exists())
            self.assertEqual(len(self.spark.read.parquet(output_path).collect()), 2)
            invalid_path = Path(output_path).parent / "declaraciones_invalidas.parquet"
            self.assertTrue((invalid_path / "_SUCCESS").exists())
            self.assertEqual(len(self.spark.read.parquet(str(invalid_path)).collect()), 0)
            self.assertFalse(
                (Path(output_path).parent / "declarationes_validas.parquet").exists()
            )


if __name__ == "__main__":
    unittest.main()
