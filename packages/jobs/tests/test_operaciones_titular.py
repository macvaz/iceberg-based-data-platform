import unittest
from dataclasses import replace
from unittest.mock import Mock, call, patch

from datamodel.modules.registry import get_module_definition
from datamodel.tables.registry import get_table_definition
from jobs.consolidation.plugins.operaciones_titular import (
    _MODULE_VALIDATION_FORMULAS,
    _load_module_validation_failures,
    build_operaciones_titular_dataframe,
)
from jobs.etls.consolidate import consolidate_module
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
                    ("E1", 202603, "NO_HOLDER"),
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
                ("E1", 202603, "BAD", "H1", "T11", -100, 0, 0, 0),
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

    def test_consolidates_all_operations_and_preserves_holder_amounts(self):
        result = build_operaciones_titular_dataframe(
            self.operations, self.direct, self.indirect
        )
        rows = result.collect()
        self.assertEqual(
            result.columns,
            [
                column.name
                for column in get_table_definition("operaciones_titular").columns
            ],
        )
        self.assertEqual(len(rows), 9)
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
        self.assertTrue(
            all(
                row.codigo_titular is not None
                for row in rows
                if row.codigo_operacion != "NO_HOLDER"
            )
        )
        self.assertTrue(
            any(
                row.entidad == "E1"
                and row.fproceso == 202603
                and row.codigo_operacion == "BAD"
                for row in rows
            )
        )
        no_holder = [
            row for row in rows if row.codigo_operacion == "NO_HOLDER"
        ]
        self.assertEqual(len(no_holder), 1)
        self.assertIsNone(no_holder[0].codigo_titular)
        self.assertIsNone(no_holder[0].naturaleza_intervencion)
        self.assertEqual(no_holder[0].riesgo_directo_dispuesto_total, 0)
        self.assertEqual(no_holder[0].riesgo_indirecto_dispuesto_total, 0)

    def test_consolidation_filters_failed_operations_but_replaces_their_keys(self):
        failures = self.spark.createDataFrame(
            [
                (202603, "E1", "BAD"),
                (202603, "E1", "NO_HOLDER"),
            ],
            "fproceso int, entidad string, codigo_operacion string",
        )
        tables = {
            "`iceberg_catalog`.`raw`.`di001`": self.operations,
            "`iceberg_catalog`.`raw`.`di002`": self.direct,
            "`iceberg_catalog`.`raw`.`di003`": self.indirect,
        }
        events = []
        with (
            patch.object(self.spark, "table", side_effect=tables.__getitem__) as table,
            patch(
                "jobs.consolidation.plugins.operaciones_titular.run_formulas",
                side_effect=lambda *_args, **_kwargs: events.append("validate"),
            ) as run_formulas,
            patch(
                "jobs.consolidation.plugins.operaciones_titular._load_module_validation_failures",
                side_effect=lambda *_args, **_kwargs: (
                    events.append("load_failures"),
                    failures,
                )[1],
            ) as load_failures,
            patch(
                "jobs.etls.consolidate.merge_dataframe",
                side_effect=lambda *_args, **_kwargs: events.append("merge"),
            ) as merge,
        ):
            module = get_module_definition("module_i")
            consolidate_module(file_date="20260320", module=module, spark=self.spark)
            merged = merge.call_args.args[0].collect()
            replace_keys = merge.call_args.kwargs["replace_keys"].collect()
        self.assertEqual(table.call_args_list, [call(name) for name in tables])
        run_formulas.assert_called_once_with(
            self.spark,
            _MODULE_VALIDATION_FORMULAS,
            "20260320",
            application="crg",
            module=module,
            module_id="I",
            source_overrides={
                ("raw", "di001"): self.operations,
                ("raw", "di002"): self.direct,
                ("raw", "di003"): self.indirect,
            },
        )
        load_failures.assert_called_once_with(self.spark, "20260320", module)
        self.assertEqual(events, ["validate", "load_failures", "merge"])
        self.assertEqual(len(merged), 5)
        self.assertNotIn("validaciones_incumplidas", merged[0].asDict())
        nullable_columns = {"relacion_solidaria_colectiva", "numero_participantes"}
        self.assertTrue(
            all(
                value is not None
                for row in merged
                for name, value in row.asDict().items()
                if name not in nullable_columns
            )
        )
        self.assertFalse(
            any(
                (row.fproceso, row.entidad, row.codigo_operacion)
                in {(202603, "E1", "BAD"), (202603, "E1", "NO_HOLDER")}
                for row in merged
            )
        )
        self.assertTrue(all(row.relacion_solidaria_colectiva is None for row in merged))
        self.assertTrue(all(row.numero_participantes is None for row in merged))
        self.assertEqual(
            {(row.fproceso, row.entidad, row.codigo_operacion) for row in replace_keys},
            {
                (202603, "E1", "OK"),
                (202603, "E1", "BAD"),
                (202603, "E2", "BAD"),
                (202604, "E1", "BAD"),
                (202603, "E1", "NO_HOLDER"),
                (202603, "E1", "ORPHAN"),
            },
        )
        self.assertEqual(merge.call_args.args[1].name, "operaciones_titular")
        self.assertEqual(merge.call_args.args[2], "exposed")

    def test_module_validation_failures_are_loaded_from_the_requested_date(self):
        spark = Mock()
        with patch.dict("os.environ", {"ICEBERG_CATALOG_BUCKET": "test-bucket"}):
            failures = _load_module_validation_failures(
                spark, "20260320", get_module_definition("module_i")
            )

        self.assertIs(failures, spark.read.parquet.return_value)
        spark.read.parquet.assert_called_once_with(
            "s3a://test-bucket/staging/temp/20260320/CRG/Modulo_I/"
            "validaciones_modulos.parquet"
        )

    def test_custom_sources_are_used_for_transformation_and_real_validations(self):
        module = replace(
            get_module_definition("module_i"),
            raw_tables={
                "DI001": "operations_input",
                "DI002": "direct_input",
                "DI003": "indirect_input",
            },
        )
        tables = {
            "`iceberg_catalog`.`staging`.`raw`.`operations_input`": self.operations,
            "`iceberg_catalog`.`staging`.`raw`.`direct_input`": self.direct,
            "`iceberg_catalog`.`staging`.`raw`.`indirect_input`": self.indirect,
        }
        with (
            patch.object(self.spark, "table", side_effect=tables.__getitem__) as table,
            patch("jobs.validations.engine.validation.store_results") as store,
            patch(
                "jobs.consolidation.plugins.operaciones_titular._load_module_validation_failures",
                side_effect=lambda *_args: store.call_args.args[1],
            ),
            patch("jobs.etls.consolidate.merge_dataframe") as merge,
        ):
            consolidate_module(
                "20260320",
                module,
                source_namespace="staging.raw",
                target_namespace="analytics",
                spark=self.spark,
            )
            rows = merge.call_args.args[0].collect()
            replacement_keys = merge.call_args.kwargs["replace_keys"].collect()
        self.assertEqual(table.call_args_list, [call(name) for name in tables])
        self.assertEqual(len(rows), 5)
        self.assertFalse(
            any(
                row.entidad == "E1"
                and row.fproceso == 202603
                and row.codigo_operacion in {"BAD", "NO_HOLDER"}
                for row in rows
            )
        )
        self.assertEqual(len(replacement_keys), 6)
        self.assertEqual(merge.call_args.args[2], "analytics")
        self.assertIs(store.call_args.kwargs["module"], module)

    def test_gtr_module_validation_failures_use_gtr_staging_directory(self):
        spark = Mock()
        with patch.dict("os.environ", {"ICEBERG_CATALOG_BUCKET": "test-bucket"}):
            failures = _load_module_validation_failures(
                spark, "20260320", get_module_definition("module_a1")
            )

        self.assertIs(failures, spark.read.parquet.return_value)
        spark.read.parquet.assert_called_once_with(
            "s3a://test-bucket/staging/temp/20260320/GTR/Modulo_A1/"
            "validaciones_modulos.parquet"
        )

    def test_dataframe_builder_keeps_rows_for_validation_filtering(self):
        rows = build_operaciones_titular_dataframe(
            self.operations, self.direct, self.indirect
        ).collect()
        bad_holders = {
            row.codigo_titular
            for row in rows
            if (row.fproceso, row.entidad, row.codigo_operacion)
            == (202603, "E1", "BAD")
        }
        self.assertEqual(bad_holders, {"H1", "H2", "H3"})
