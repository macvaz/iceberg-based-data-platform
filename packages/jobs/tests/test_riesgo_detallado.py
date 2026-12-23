import unittest
from unittest.mock import patch

from datamodel.tables.registry import get_table_definition
from jobs.etls.riesgo_detallado import (
    build_riesgo_detallado_dataframe,
    consolidate_risk,
)
from pyspark.sql import SparkSession


class RiesgoDetalladoTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("riesgo-detallado-tests")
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
        result = build_riesgo_detallado_dataframe(
            self.operations, self.direct, self.indirect, self.failures
        )
        rows = result.collect()
        self.assertEqual(
            result.columns,
            [
                column.name
                for column in get_table_definition("riesgo_detallado").columns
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
        self.assertTrue(all(row.validaciones_incumplidas == [] for row in rows))
        self.assertFalse(
            any(
                row.entidad == "E1"
                and row.fproceso == 202603
                and row.codigo_operacion == "BAD"
                for row in rows
            )
        )

    def test_consolidation_replaces_invalid_holder_groups_with_diagnostics(self):
        tables = {
            "`iceberg_catalog`.`raw`.`DI001`": self.operations,
            "`iceberg_catalog`.`raw`.`DI002`": self.direct,
            "`iceberg_catalog`.`raw`.`DI003`": self.indirect,
            "`iceberg_catalog`.`exposed`.`riesgo_detallado`": self.failures,
        }
        with (
            patch.object(self.spark, "table", side_effect=tables.__getitem__),
            patch("jobs.etls.riesgo_detallado.merge_dataframe") as merge,
        ):
            consolidate_risk(spark=self.spark)
            merged = merge.call_args.args[0].collect()
        rejected = [row for row in merged if row.validaciones_incumplidas]
        self.assertEqual({row.codigo_titular for row in rejected}, {"H1", "H2", "H3"})
        self.assertTrue(
            all(row.validaciones_incumplidas == ["ML003"] for row in rejected)
        )
        self.assertTrue(
            all(row.riesgo_directo_dispuesto_total is None for row in rejected)
        )
        self.assertEqual(merge.call_args.args[1].name, "riesgo_detallado")
        self.assertEqual(merge.call_args.args[2], "exposed")
