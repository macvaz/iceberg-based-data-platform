import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from datamodel.modules.registry import get_module_definition
from datamodel.tables.registry import get_table_definition
from jobs.catalog.catalog_management import SparkCatalog
from jobs.etls.ingestors.module_i import (
    _record_level_validation_path,
    _spark_read_path,
    ingest_module_i,
)
from pyspark.sql import SparkSession

MODULE_I_FIELDS = get_module_definition("module_i").fields
MODULE_I_DEFINITION = get_module_definition("module_i")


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
        self.assertEqual(
            _record_level_validation_path(
                "s3://lakehouse/staging/input/entidad/0049/modulo/i/module_i.txt"
            ),
            "s3a://lakehouse/staging/temp/validations_all.parquet",
        )
        self.assertEqual(
            _record_level_validation_path(
                "s3://lakehouse/staging/input/20261224/E0049-MODULEi-S2.txt"
            ),
            "s3a://lakehouse/staging/temp/20261224/validations_all.parquet",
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
            records.append(self._record(record_type, values))
        records.append(self._record("ZI990"))
        path = (
            Path(directory)
            / "staging"
            / "input"
            / "entidad"
            / "0049"
            / "modulo"
            / "i"
            / "module_i.txt"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(records) + "\n", encoding="utf-8")
        return path

    def test_ingests_detail_records_and_validates_trailer(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self._module_i_file(directory)
            catalog = SparkCatalog(self.spark)
            with (
                patch.object(catalog, "write") as write,
                patch(
                    "jobs.etls.ingestors.module_i.get_table_definition",
                    wraps=get_table_definition,
                ) as get_definition,
                patch.object(self.spark, "sql") as sql,
            ):
                counts = ingest_module_i(
                    str(source),
                    MODULE_I_DEFINITION,
                    namespace="analytics",
                    mode="overwrite",
                    catalog=catalog,
                )
                sql.assert_not_called()

            self.assertEqual(
                counts,
                {"DI001": 1, "DI002": 1, "DI003": 1},
            )
            self.assertEqual(
                [call.args[0] for call in write.call_args_list],
                ["di001", "di002", "di003"],
            )
            self.assertEqual(
                [call.args[0] for call in get_definition.call_args_list],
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
            self.assertEqual(written["di002"]["codigo_titular_riesgo"], "ES12345678A")
            self.assertEqual(written["di001"]["fecha_referencia"], 20260331)
            self.assertEqual(
                self.spark.read.parquet(
                    _record_level_validation_path(str(source))
                ).count(),
                0,
            )

    def test_copies_invalid_detail_records_to_temp(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self._module_i_file(directory)
            source_lines = source.read_text(encoding="utf-8").splitlines()
            invalid_line = self._record(
                "DI001",
                {
                    "tipo_declaracion": "A",
                    "codigo_operacion": "BAD-OPERATION",
                    "tipo_producto": "BAD",
                },
            )
            source_lines.insert(-1, invalid_line)
            source.write_text("\n".join(source_lines) + "\n", encoding="utf-8")
            catalog = SparkCatalog(self.spark)

            with (
                patch.object(catalog, "write") as write,
                patch.object(self.spark, "sql") as sql,
            ):
                counts = ingest_module_i(
                    str(source), MODULE_I_DEFINITION, catalog=catalog
                )
                sql.assert_not_called()

            self.assertEqual(counts, {"DI001": 1, "DI002": 1, "DI003": 1})
            self.assertEqual(
                [call.args[0] for call in write.call_args_list],
                ["di001", "di002", "di003"],
            )
            self.assertTrue(
                all(call.args[2].count() == 1 for call in write.call_args_list)
            )
            self.assertEqual(
                [
                    row["__original_source_line"]
                    for row in self.spark.read.parquet(
                        _record_level_validation_path(str(source))
                    ).collect()
                ],
                [invalid_line],
            )

    def test_rejects_unrecognized_or_wrong_length_lines(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "invalid.txt"
            source.write_text("DI000\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "recognized 500-character"):
                ingest_module_i(
                    str(source),
                    MODULE_I_DEFINITION,
                    spark=self.spark,
                )

    def test_rejected_operation_is_copied_to_temp(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self._module_i_file(directory)
            source_lines = source.read_text(encoding="utf-8").splitlines()
            field = next(
                field
                for field in MODULE_I_FIELDS
                if field.record_type == "DI001" and field.field_name == "tipo_producto"
            )
            start = field.start_position - 1
            line = source_lines[1]
            source_lines[1] = line[:start] + "BAD" + line[start + field.length :]
            source.write_text("\n".join(source_lines) + "\n", encoding="utf-8")
            catalog = SparkCatalog(self.spark)
            with (
                patch.object(catalog, "write") as write,
                patch.object(self.spark, "sql") as sql,
            ):
                counts = ingest_module_i(
                    str(source), MODULE_I_DEFINITION, catalog=catalog
                )
                sql.assert_not_called()
            self.assertEqual(counts, {"DI001": 0, "DI002": 1, "DI003": 1})
            self.assertEqual(
                [call.args[0] for call in write.call_args_list], ["di002", "di003"]
            )
            self.assertEqual(
                [
                    row["__original_source_line"]
                    for row in self.spark.read.parquet(
                        _record_level_validation_path(str(source))
                    ).collect()
                ],
                [source_lines[1]],
            )

    def test_rejects_records_without_diagnostic_keys_to_temp(self):
        with tempfile.TemporaryDirectory() as directory:
            source = self._module_i_file(directory)
            source_lines = source.read_text(encoding="utf-8").splitlines()
            invalid_line = self._record(
                "DI002", {"tipo_declaracion": "A", "tipo_intervencion": "T11"}
            )
            source_lines.insert(-1, invalid_line)
            source.write_text("\n".join(source_lines) + "\n", encoding="utf-8")
            catalog = SparkCatalog(self.spark)

            with (
                patch.object(catalog, "write") as write,
                patch.object(self.spark, "sql") as sql,
            ):
                counts = ingest_module_i(
                    str(source), MODULE_I_DEFINITION, catalog=catalog
                )
                sql.assert_not_called()

            self.assertEqual(counts, {"DI001": 1, "DI002": 1, "DI003": 1})
            self.assertEqual(
                [call.args[0] for call in write.call_args_list],
                ["di001", "di002", "di003"],
            )
            self.assertTrue(
                all(call.args[2].count() == 1 for call in write.call_args_list)
            )
            self.assertEqual(
                [
                    row["__original_source_line"]
                    for row in self.spark.read.parquet(
                        _record_level_validation_path(str(source))
                    ).collect()
                ],
                [invalid_line],
            )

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
                        ingest_module_i(
                            str(source),
                            MODULE_I_DEFINITION,
                            spark=self.spark,
                        )


if __name__ == "__main__":
    unittest.main()
