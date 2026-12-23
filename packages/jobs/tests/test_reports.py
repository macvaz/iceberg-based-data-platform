import os
import tempfile
import unittest
from unittest.mock import patch

from jobs.etls.reports import (
    _AMOUNT_COLUMNS,
    _RISK_KEYS,
    build_report_dataframe,
    generate_report,
    report_output_path,
)
from pyspark.sql import SparkSession


class ReportsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("reports-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _operations(self):
        dimensions = {
            "tipo_producto": "V19",
            "naturaleza_intervencion": "T11",
            "relacion_solidaria_colectiva": "T09",
            "numero_participantes": 2,
            "moneda": "EUR",
            "plazo_residual": "L08",
            "tipo_garantia_real_principal": "G13",
            "cobertura_garantia_real": "E14",
            "tipo_garantia_personal_principal": "G01",
            "cobertura_garantia_personal": "E15",
            "situacion_operacion": "I16",
        }
        rows = []
        for period, holder, operation, product, amount in (
            (202603, "H1", "OP1", "V19", 10),
            (202603, "H1", "OP2", "V19", 20),
            (202603, "H1", "OP3", "V20", 30),
            (202603, "H2", "OP4", "V19", 40),
            (202604, "H1", "OP5", "V19", 50),
        ):
            row = {
                "fproceso": period,
                "codigo_titular": holder,
                "codigo_operacion": operation,
                **(dimensions | {"tipo_producto": product}),
            }
            row.update({column: amount for column in _AMOUNT_COLUMNS})
            rows.append(row)
        return self.spark.createDataFrame(rows)

    def test_detailed_report_filters_matching_holder_and_period(self):
        detailed = build_report_dataframe(
            self._operations(), 202603, "H1", "detailed"
        )

        rows = detailed.collect()
        self.assertEqual(
            {row.codigo_operacion for row in rows}, {"OP1", "OP2", "OP3"}
        )
        self.assertTrue(
            all(
                row.fproceso == 202603 and row.codigo_titular == "H1"
                for row in rows
            )
        )

    def test_aggregated_report_sums_amounts_by_risk_keys(self):
        aggregated = build_report_dataframe(
            self._operations(), 202603, "H1", "aggregated"
        )

        rows = aggregated.collect()
        by_product = {row.tipo_producto: row for row in rows}
        self.assertEqual(set(by_product), {"V19", "V20"})
        self.assertEqual(by_product["V19"].riesgo_directo_dispuesto_total, 30)
        self.assertEqual(by_product["V20"].riesgo_directo_dispuesto_total, 30)
        self.assertEqual(by_product["V19"].riesgo_indirecto_no_dispuesto, 30)
        self.assertEqual(
            set(aggregated.columns),
            {"fproceso", "codigo_titular", *_RISK_KEYS, *_AMOUNT_COLUMNS},
        )

    def test_invalid_report_type_is_rejected(self):
        operations = self._operations()
        with self.assertRaisesRegex(ValueError, "report_type"):
            build_report_dataframe(operations, 202603, "H1", "summary")

    def test_output_path_uses_bucket_and_holder_period_filename(self):
        self.assertEqual(
            report_output_path(
                202603, "H123", "aggregated", bucket="test-bucket"
            ),
            "s3a://test-bucket/staging/reports/H123-202603-aggregated.report.parquet",
        )

    def test_generate_report_reads_exposed_table_and_writes_parquet(self):
        operations = self._operations()
        with tempfile.TemporaryDirectory() as temp_dir:
            destination = os.path.join(temp_dir, "holder.report.parquet")
            with patch.object(
                self.spark, "table", return_value=operations
            ) as table:
                result = generate_report(
                    202603,
                    "H1",
                    "aggregated",
                    output_path=destination,
                    spark=self.spark,
                )

            self.assertEqual(result, destination)
            table.assert_called_once_with(
                "`iceberg_catalog`.`exposed`.`operaciones_titular`"
            )
            written = self.spark.read.parquet(destination).collect()
            self.assertEqual(len(written), 2)


if __name__ == "__main__":
    unittest.main()
