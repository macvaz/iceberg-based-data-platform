import unittest
from unittest.mock import call, patch

from datamodel.tables.registry import get_table_definition
from jobs.etls.riesgo_agregado import aggregate_risk, build_riesgo_agregado_dataframe
from pyspark.sql import SparkSession

RISK_COLUMNS = (
    "riesgo_directo_dispuesto_total",
    "riesgo_directo_dispuesto_vencido",
    "riesgo_directo_intereses_demora_dispuesto",
    "riesgo_directo_no_dispuesto",
    "riesgo_indirecto_dispuesto_total",
    "riesgo_indirecto_dispuesto_vencido",
    "riesgo_indirecto_intereses_demora_dispuesto",
    "riesgo_indirecto_no_dispuesto",
)


class RiesgoAgregadoTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("riesgo-agregado-etl-test")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _detailed(self, records):
        defaults = {
            "fproceso": 202603,
            "codigo_titular": "H1",
            "codigo_operacion": "OP1",
            "entidad": "E1",
            "tipo_producto": "V19",
            "naturaleza_intervencion": "T11",
            "relacion_solidaria_colectiva": None,
            "numero_participantes": None,
            "moneda": "EUR",
            "plazo_residual": "L08",
            "tipo_garantia_real_principal": "G13",
            "cobertura_garantia_real": "E14",
            "tipo_garantia_personal_principal": "G01",
            "cobertura_garantia_personal": "E15",
            "situacion_operacion": "I16",
            **dict.fromkeys(RISK_COLUMNS, 0),
        }
        return self.spark.createDataFrame(
            [defaults | record for record in records],
            "fproceso int, codigo_titular string, codigo_operacion string, entidad string, "
            "tipo_producto string, naturaleza_intervencion string, "
            "relacion_solidaria_colectiva string, numero_participantes int, moneda string, "
            "plazo_residual string, tipo_garantia_real_principal string, "
            "cobertura_garantia_real string, tipo_garantia_personal_principal string, "
            "cobertura_garantia_personal string, situacion_operacion string, "
            + ", ".join(f"{name} long" for name in RISK_COLUMNS),
        )

    def test_aggregates_detailed_risk_across_operations_and_entities(self):
        detailed = self._detailed(
            [
                dict(zip(RISK_COLUMNS, (10, 2, 1, 4, 3, 1, 1, 2), strict=True)),
                {
                    "codigo_operacion": "OP2",
                    "entidad": "E2",
                    **dict(zip(RISK_COLUMNS, (20, 3, 2, 5, 7, 2, 1, 3), strict=True)),
                },
                {"codigo_titular": "H2", "riesgo_indirecto_dispuesto_total": 11},
                {"codigo_titular": "H3", "riesgo_directo_dispuesto_total": 100},
            ]
        )
        result = build_riesgo_agregado_dataframe(detailed)
        rows = {row.codigo_titular: row.asDict() for row in result.collect()}

        self.assertEqual(set(rows), {"H1", "H2", "H3"})
        self.assertEqual(
            tuple(rows["H1"][name] for name in RISK_COLUMNS),
            (30, 5, 3, 9, 10, 3, 2, 5),
        )
        self.assertEqual(rows["H2"]["riesgo_directo_dispuesto_total"], 0)
        self.assertEqual(rows["H2"]["riesgo_indirecto_dispuesto_total"], 11)
        self.assertEqual(rows["H3"]["riesgo_directo_dispuesto_total"], 100)
        self.assertEqual(rows["H3"]["riesgo_indirecto_dispuesto_total"], 0)
        self.assertEqual(rows["H1"]["fproceso"], 202603)
        self.assertIsNone(rows["H1"]["relacion_solidaria_colectiva"])
        self.assertIsNone(rows["H1"]["numero_participantes"])
        self.assertTrue(all(row["fecha_hora"] is not None for row in rows.values()))
        self.assertEqual(
            result.columns,
            [column.name for column in get_table_definition("riesgo_agregado").columns],
        )

    def test_preserves_periods_and_all_risk_dimensions_including_zero_amounts(self):
        detailed = self._detailed(
            [
                {},
                {"fproceso": 202604},
                {"moneda": "USD"},
                {"naturaleza_intervencion": "T19"},
                {"tipo_producto": "V24"},
                {"relacion_solidaria_colectiva": "R01", "numero_participantes": 2},
                {"relacion_solidaria_colectiva": "R01", "numero_participantes": 3},
            ]
        )
        rows = build_riesgo_agregado_dataframe(detailed).collect()
        self.assertEqual(len(rows), 7)
        self.assertEqual({row.fproceso for row in rows}, {202603, 202604})
        self.assertEqual({row.moneda for row in rows}, {"EUR", "USD"})
        self.assertEqual({row.naturaleza_intervencion for row in rows}, {"T11", "T19"})
        self.assertEqual({row.tipo_producto for row in rows}, {"V19", "V24"})
        self.assertEqual(
            {
                row.numero_participantes
                for row in rows
                if row.relacion_solidaria_colectiva == "R01"
            },
            {2, 3},
        )
        self.assertTrue(all(row[name] == 0 for row in rows for name in RISK_COLUMNS))

    def test_empty_details_produce_no_aggregates(self):
        result = build_riesgo_agregado_dataframe(self._detailed([]))
        self.assertEqual(result.count(), 0)
        self.assertEqual(
            result.columns,
            [column.name for column in get_table_definition("riesgo_agregado").columns],
        )

    def test_reads_only_detailed_risk_and_merges_to_configured_namespace(self):
        detailed = self._detailed([{"riesgo_directo_dispuesto_total": 10}])
        for options, source, target in (
            ({}, "exposed", "exposed"),
            (
                {
                    "source_namespace": "staging.exposed",
                    "target_namespace": "analytics",
                },
                "staging`.`exposed",
                "analytics",
            ),
        ):
            with (
                self.subTest(options=options),
                patch.object(self.spark, "table", return_value=detailed) as table,
                patch("jobs.etls.riesgo_agregado.merge_dataframe") as merge,
            ):
                result = aggregate_risk(spark=self.spark, **options)
                self.assertEqual(
                    table.call_args_list,
                    [
                        call(f"`iceberg_catalog`.`{source}`.`riesgo_detallado`"),
                        call(f"`iceberg_catalog`.`{target}`.`riesgo_agregado`"),
                    ],
                )
                merge.assert_called_once()
                self.assertIs(result, merge.return_value)
                self.assertEqual(merge.call_args.args[1].name, "riesgo_agregado")
                self.assertEqual(merge.call_args.args[2], target)
                merged = merge.call_args.args[0].collect()
                self.assertEqual(len(merged), 1)
                self.assertEqual(merged[0].riesgo_directo_dispuesto_total, 10)
                self.assertEqual(
                    merge.call_args.kwargs["replace_keys"].columns,
                    ["codigo_titular", "fproceso"],
                )

    def test_rerun_removes_aggregate_groups_without_valid_details(self):
        previous = build_riesgo_agregado_dataframe(
            self._detailed([{"codigo_titular": "REJECTED"}])
        )
        tables = {
            "`iceberg_catalog`.`exposed`.`riesgo_detallado`": self._detailed([]),
            "`iceberg_catalog`.`exposed`.`riesgo_agregado`": previous,
        }
        with (
            patch.object(self.spark, "table", side_effect=tables.__getitem__),
            patch("jobs.etls.riesgo_agregado.merge_dataframe") as merge,
        ):
            aggregate_risk(spark=self.spark)
            self.assertEqual(merge.call_args.args[0].count(), 0)
            keys = merge.call_args.kwargs["replace_keys"].collect()
            self.assertEqual(
                [(row.codigo_titular, row.fproceso) for row in keys],
                [("REJECTED", 202603)],
            )


if __name__ == "__main__":
    unittest.main()
