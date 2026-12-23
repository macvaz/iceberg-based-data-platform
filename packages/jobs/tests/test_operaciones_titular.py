import unittest
from unittest.mock import call, patch

from datamodel.tables.registry import get_table_definition
from jobs.etls.operaciones_titular import (
    build_operaciones_titular_dataframe,
    consolidate_risk,
)
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession


class OperacionesTitularTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("operaciones-titular-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.operations = self.spark.createDataFrame(
            [
                (
                    entity,
                    period,
                    operation,
                    "V19",
                    "EUR",
                    "L08",
                    "G13",
                    "E14",
                    "G01",
                    "E15",
                    "I16",
                )
                for entity, period, operation in (
                    ("E1", 202603, "OK"),
                    ("E1", 202603, "BAD"),
                    ("E2", 202603, "BAD"),
                    ("E1", 202604, "BAD"),
                )
            ],
            "codigo_entidad string, proceso int, codigo_operacion string, "
            "tipo_producto string, moneda string, plazo_residual string, "
            "tipo_garantia_real string, cobertura_garantia_real string, "
            "tipo_garantia_personal string, cobertura_garantia_personal string, "
            "situacion_operacion string",
        )
        self.direct = self.spark.createDataFrame(
            [
                ("E1", 202603, "OK", "H1", "T11", 10, 2, 1, 4),
                ("E1", 202603, "OK", "H2", "T11", 20, 3, 2, 5),
                ("E1", 202603, "BAD", "H1", "T11", 100, 0, 0, 0),
                ("E1", 202603, "BAD", "H2", "T11", 200, 0, 0, 0),
                ("E2", 202603, "BAD", "H1", "T11", 30, 0, 0, 0),
                ("E1", 202604, "BAD", "H1", "T11", 40, 0, 0, 0),
                ("E1", 202603, "ORPHAN", "H1", "T11", 999, 0, 0, 0),
            ],
            "codigo_entidad string, proceso int, codigo_operacion string, "
            "codigo_titular_riesgo string, tipo_intervencion string, "
            "directo_dispuesto_total long, directo_vencido long, "
            "directo_interes_mora long, directo_disponible long",
        )
        self.indirect = self.spark.createDataFrame(
            [
                ("E1", 202603, "OK", "H1", "T11", 3, 1, 1, 2),
                ("E1", 202603, "OK", "H3", "T11", 7, 2, 1, 3),
                ("E1", 202603, "BAD", "H3", "T11", 300, 0, 0, 0),
            ],
            "codigo_entidad string, proceso int, codigo_operacion string, "
            "codigo_titular_riesgo string, tipo_intervencion string, "
            "indirecto_dispuesto_total long, indirecto_vencido long, "
            "indirecto_interes_mora long, indirecto_disponible long",
        )
        self.failures = self.spark.createDataFrame(
            [(202603, "E1", "BAD", "H1", ["ML003"])],
            "fproceso int, entidad string, codigo_operacion string, "
            "codigo_titular string, validaciones_incumplidas array<string>",
        )

    def test_consolidates_own_holder_amounts_and_excludes_invalid_operations(self):
        result = build_operaciones_titular_dataframe(
            self.operations, self.direct, self.indirect, self.failures
        )
        rows = result.collect()
        self.assertEqual(
            result.columns,
            [
                column.name
                for column in get_table_definition("operaciones_titular").columns
            ],
        )
        self.assertEqual(len(rows), 5)
        holders = {
            row.codigo_titular: row for row in rows if row.codigo_operacion == "OK"
        }
        self.assertEqual(holders["H1"].riesgo_directo_dispuesto_total, 10)
        self.assertEqual(holders["H1"].riesgo_indirecto_dispuesto_total, 3)
        self.assertEqual(holders["H2"].riesgo_directo_dispuesto_total, 20)
        self.assertEqual(holders["H2"].riesgo_indirecto_dispuesto_total, 0)
        self.assertEqual(holders["H3"].riesgo_directo_dispuesto_total, 0)
        self.assertEqual(holders["H3"].riesgo_indirecto_dispuesto_total, 7)
        self.assertNotIn("validaciones_incumplidas", result.columns)
        self.assertTrue(all(row.codigo_titular is not None for row in rows))
        self.assertFalse(
            any(
                row.entidad == "E1"
                and row.fproceso == 202603
                and row.codigo_operacion == "BAD"
                for row in rows
            )
        )

    def test_consolidation_reads_staged_failures_and_writes_only_valid_risk(self):
        tables = {
            "`iceberg_catalog`.`raw`.`di001`": self.operations,
            "`iceberg_catalog`.`raw`.`di002`": self.direct,
            "`iceberg_catalog`.`raw`.`di003`": self.indirect,
        }
        with (
            patch.object(self.spark, "table", side_effect=tables.__getitem__) as table,
            patch.object(
                type(self.spark.read),
                "parquet",
                return_value=self.failures,
            ) as parquet,
            patch("jobs.etls.operaciones_titular.merge_dataframe") as merge,
        ):
            consolidate_risk(spark=self.spark)
            merged = merge.call_args.args[0].collect()
            replace_keys = merge.call_args.kwargs["replace_keys"].collect()
        self.assertEqual(table.call_args_list, [call(name) for name in tables])
        parquet.assert_called_once_with(
            "s3a://lakehouse/staging/temp/module-level-validations"
        )
        self.assertEqual(len(merged), 5)
        self.assertNotIn("validaciones_incumplidas", merged[0].asDict())
        self.assertTrue(
            all(row.riesgo_directo_dispuesto_total is not None for row in merged)
        )
        self.assertFalse(
            any(
                (row.fproceso, row.entidad, row.codigo_operacion)
                == (202603, "E1", "BAD")
                for row in merged
            )
        )
        self.assertEqual(
            {(row.fproceso, row.entidad, row.codigo_operacion) for row in replace_keys},
            {
                (202603, "E1", "OK"),
                (202603, "E1", "BAD"),
                (202603, "E2", "BAD"),
                (202604, "E1", "BAD"),
                (202603, "E1", "ORPHAN"),
            },
        )
        self.assertEqual(merge.call_args.args[1].name, "operaciones_titular")
        self.assertEqual(merge.call_args.args[2], "exposed")

    def test_consolidation_accepts_missing_validation_dataset(self):
        tables = {
            "`iceberg_catalog`.`raw`.`di001`": self.operations,
            "`iceberg_catalog`.`raw`.`di002`": self.direct,
            "`iceberg_catalog`.`raw`.`di003`": self.indirect,
        }
        missing_path = AnalysisException(
            "Path does not exist",
            errorClass="PATH_NOT_FOUND",
            messageParameters={
                "path": "s3a://lakehouse/staging/temp/module-level-validations"
            },
        )
        with (
            patch.object(self.spark, "table", side_effect=tables.__getitem__),
            patch.object(type(self.spark.read), "parquet", side_effect=missing_path),
            patch("jobs.etls.operaciones_titular.merge_dataframe") as merge,
        ):
            consolidate_risk(spark=self.spark)
            merged = merge.call_args.args[0].collect()
            replace_keys = merge.call_args.kwargs["replace_keys"].collect()

        self.assertEqual(len(merged), 8)
        self.assertTrue(
            any(
                (row.fproceso, row.entidad, row.codigo_operacion)
                == (202603, "E1", "BAD")
                for row in merged
            )
        )
        self.assertEqual(len(replace_keys), 5)

    def test_corrected_operations_return_without_clearing_mirrored_ids(self):
        rows = build_operaciones_titular_dataframe(
            self.operations,
            self.direct,
            self.indirect,
            self.failures.limit(0),
        ).collect()
        self.assertEqual(len(rows), 8)
        self.assertEqual(
            {
                row.codigo_titular
                for row in rows
                if (row.fproceso, row.entidad, row.codigo_operacion)
                == (202603, "E1", "BAD")
            },
            {"H1", "H2", "H3"},
        )

    def test_all_rejected_operations_still_replace_stale_target_rows(self):
        failures = self.spark.createDataFrame(
            [
                (202603, "E1", "OK", None, ["ML003"]),
                (202603, "E1", "BAD", "H1", ["ML001"]),
                (202603, "E2", "BAD", "H1", ["ML001"]),
                (202604, "E1", "BAD", None, ["ML003"]),
                (202602, "OLD", "REMOVED", None, ["ML003"]),
            ],
            self.failures.schema,
        )
        tables = {
            "`iceberg_catalog`.`raw`.`di001`": self.operations,
            "`iceberg_catalog`.`raw`.`di002`": self.direct,
            "`iceberg_catalog`.`raw`.`di003`": self.indirect,
        }
        with (
            patch.object(self.spark, "table", side_effect=tables.__getitem__),
            patch.object(type(self.spark.read), "parquet", return_value=failures),
            patch("jobs.etls.operaciones_titular.merge_dataframe") as merge,
        ):
            consolidate_risk(spark=self.spark)
            self.assertEqual(merge.call_args.args[0].count(), 0)
            keys = merge.call_args.kwargs["replace_keys"]
            self.assertEqual(keys.columns, ["fproceso", "entidad", "codigo_operacion"])
            self.assertEqual(keys.count(), 6)
            self.assertTrue(
                any(
                    (row.fproceso, row.entidad, row.codigo_operacion)
                    == (202602, "OLD", "REMOVED")
                    for row in keys.collect()
                )
            )
