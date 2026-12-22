import unittest

from jobs.etls.riesgo_agregado import build_riesgo_agregado_dataframe


class RiesgoAgregadoTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("riesgo-agregado-etl-test")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_inner_joins_and_aggregates_risk_across_operations(self):
        operations = self.spark.createDataFrame(
            [
                (
                    "E001",
                    202501,
                    "OP1",
                    "P01",
                    "EUR",
                    "001",
                    "R01",
                    "001",
                    "P01",
                    "C01",
                    "S01",
                ),
                (
                    "E002",
                    202501,
                    "OP2",
                    "P01",
                    "EUR",
                    "001",
                    "R01",
                    "001",
                    "P01",
                    "C01",
                    "S01",
                ),
                (
                    "E003",
                    202501,
                    "OP3",
                    "P01",
                    "EUR",
                    "001",
                    "R01",
                    "001",
                    "P01",
                    "C01",
                    "S01",
                ),
                (
                    "E004",
                    202501,
                    "OP4",
                    "P01",
                    "EUR",
                    "001",
                    "R01",
                    "001",
                    "P01",
                    "C01",
                    "S01",
                ),
            ],
            [
                "codigo_entidad",
                "proceso",
                "codigo_operacion",
                "tipo_producto",
                "moneda",
                "plazo_residual",
                "tipo_garantia_real",
                "cobertura_garantia_real",
                "tipo_garantia_personal",
                "cobertura_garantia_personal",
                "situacion_operacion",
            ],
        )
        direct = self.spark.createDataFrame(
            [
                ("E001", 202501, "OP1", "HOLDER1", "N01", 10, 2, 1, 4),
                ("E002", 202501, "OP2", "HOLDER1", "N01", 20, 3, 2, 5),
                # The DI003 holder is independent of the DI002 holder.
                ("E003", 202501, "OP3", "HOLDER1", "N01", 100, 10, 5, 20),
                # No DI003 operation matches this row, so it is excluded.
                ("E004", 202501, "OP4", "HOLDER1", "N01", 1000, 100, 50, 200),
            ],
            [
                "codigo_entidad",
                "proceso",
                "codigo_operacion",
                "codigo_titular_riesgo",
                "tipo_intervencion",
                "directo_dispuesto_total",
                "directo_vencido",
                "directo_interes_mora",
                "directo_disponible",
            ],
        )
        indirect = self.spark.createDataFrame(
            [
                ("E001", 202501, "OP1", "OTHER1", 3, 1, 1, 2),
                ("E002", 202501, "OP2", "OTHER2", 7, 2, 1, 3),
                ("E003", 202501, "OP3", "OTHER3", 11, 4, 2, 6),
            ],
            [
                "codigo_entidad",
                "proceso",
                "codigo_operacion",
                "codigo_titular_riesgo",
                "indirecto_dispuesto_total",
                "indirecto_vencido",
                "indirecto_interes_mora",
                "indirecto_disponible",
            ],
        )

        result = build_riesgo_agregado_dataframe(operations, direct, indirect)
        rows = result.collect()

        self.assertEqual(len(rows), 1)
        row = rows[0].asDict()
        self.assertEqual(row["codigo_titular"], "HOLDER1")
        self.assertEqual(row["fproceso"], 202501)
        self.assertEqual(row["riesgo_directo_dispuesto_total"], 130)
        self.assertEqual(row["riesgo_directo_dispuesto_vencido"], 15)
        self.assertEqual(row["riesgo_directo_intereses_demora_dispuesto"], 8)
        self.assertEqual(row["riesgo_directo_no_dispuesto"], 29)
        self.assertEqual(row["riesgo_indirecto_dispuesto_total"], 21)
        self.assertEqual(row["riesgo_indirecto_dispuesto_vencido"], 7)
        self.assertEqual(row["riesgo_indirecto_intereses_demora_dispuesto"], 4)
        self.assertEqual(row["riesgo_indirecto_no_dispuesto"], 11)
        self.assertIsNone(row["relacion_solidaria_colectiva"])
        self.assertIsNone(row["numero_participantes"])
        self.assertIsNotNone(row["fecha_hora"])


if __name__ == "__main__":
    unittest.main()
