import unittest
from dataclasses import replace
from unittest.mock import Mock, patch

from datamodel.modules.registry import (
    ConsolidationDefinition,
    ConsolidationTarget,
    get_module_definition,
)
from datamodel.tables.registry import get_table_definition
from jobs.consolidation.contracts import ConsolidationContext, ConsolidationResult
from jobs.consolidation.registry import PLUGINS
from jobs.etls.consolidate import consolidate_module


class ConsolidationRunnerTests(unittest.TestCase):
    def setUp(self):
        self.module = get_module_definition("module_i")
        self.spark = Mock()
        self.plugin = Mock(required_record_types=("DI001", "DI002", "DI003"))
        self.result = ConsolidationResult(rows=Mock(), replace_keys=Mock())
        self.plugin.build.return_value = self.result

    def test_routes_module_configuration_to_the_shared_writer(self):
        module = replace(
            self.module,
            consolidations=(
                ConsolidationDefinition(
                    "operaciones_titular",
                    ConsolidationTarget("analytics", "operaciones_titular"),
                ),
            ),
        )
        with (
            patch.dict(PLUGINS, {"operaciones_titular": self.plugin}),
            patch("jobs.etls.consolidate.merge_dataframe") as merge,
        ):
            results = consolidate_module("20260320", module, spark=self.spark)
        self.assertEqual(results, {"analytics.operaciones_titular": merge.return_value})
        self.plugin.build.assert_called_once_with(
            ConsolidationContext(self.spark, module, "20260320", "raw")
        )
        merge.assert_called_once_with(
            self.result.rows,
            get_table_definition("operaciones_titular"),
            "analytics",
            replace_keys=self.result.replace_keys,
        )

    def test_namespace_overrides_are_forwarded(self):
        with (
            patch.dict(PLUGINS, {"operaciones_titular": self.plugin}),
            patch("jobs.etls.consolidate.merge_dataframe") as merge,
        ):
            results = consolidate_module(
                "20260320",
                self.module,
                source_namespace="staging.raw",
                target_namespace="analytics",
                spark=self.spark,
            )
        self.assertEqual(
            self.plugin.build.call_args.args[0].source_namespace, "staging.raw"
        )
        self.assertEqual(merge.call_args.args[2], "analytics")
        self.assertEqual(list(results), ["analytics.operaciones_titular"])

    def test_multiple_plugins_use_their_own_configured_destinations(self):
        second = Mock(required_record_types=())
        second.build.return_value = ConsolidationResult(
            rows=Mock(), replace_keys=Mock()
        )
        module = replace(
            self.module,
            consolidations=(
                *self.module.consolidations,
                ConsolidationDefinition(
                    "another_plugin", ConsolidationTarget("raw", "gtr21")
                ),
            ),
        )
        with (
            patch.dict(
                PLUGINS, {"operaciones_titular": self.plugin, "another_plugin": second}
            ),
            patch("jobs.etls.consolidate.merge_dataframe") as merge,
        ):
            results = consolidate_module("20260320", module, spark=self.spark)
        self.assertEqual(list(results), ["exposed.operaciones_titular", "raw.gtr21"])
        self.assertEqual(merge.call_count, 2)
        self.assertEqual(merge.call_args.args[1].name, "gtr21")
        self.assertIs(
            merge.call_args.kwargs["replace_keys"],
            second.build.return_value.replace_keys,
        )

    def test_unconfigured_module_is_rejected_before_spark(self):
        with (
            patch("jobs.etls.consolidate.SparkCatalog") as catalog,
            self.assertRaisesRegex(
                ValueError, "Consolidation not supported.*Modulo_A1"
            ),
        ):
            consolidate_module("20260320", get_module_definition("module_a1"))
        catalog.assert_not_called()

    def test_all_plugins_are_resolved_before_any_build_or_write(self):
        module = replace(
            self.module,
            consolidations=(
                *self.module.consolidations,
                ConsolidationDefinition("missing", ConsolidationTarget("raw", "gtr21")),
            ),
        )
        with (
            patch.dict(PLUGINS, {"operaciones_titular": self.plugin}),
            patch("jobs.etls.consolidate.SparkCatalog") as catalog,
            patch("jobs.etls.consolidate.merge_dataframe") as merge,
            self.assertRaisesRegex(ValueError, "Unknown consolidation plugin: missing"),
        ):
            consolidate_module("20260320", module)
        self.plugin.build.assert_not_called()
        merge.assert_not_called()
        catalog.assert_not_called()

    def test_missing_required_sources_are_rejected_before_spark(self):
        module = replace(self.module, raw_tables={"DI001": "di001"})
        with (
            patch("jobs.etls.consolidate.SparkCatalog") as catalog,
            self.assertRaisesRegex(
                ValueError, "requires module record types: DI002, DI003"
            ),
        ):
            consolidate_module("20260320", module)
        catalog.assert_not_called()

    def test_invalid_destination_is_rejected_before_spark(self):
        module = replace(
            self.module,
            consolidations=(
                ConsolidationDefinition(
                    "operaciones_titular", ConsolidationTarget("exposed", "missing")
                ),
            ),
        )
        with (
            patch("jobs.etls.consolidate.SparkCatalog") as catalog,
            self.assertRaisesRegex(KeyError, "Unknown table definition"),
        ):
            consolidate_module("20260320", module)
        catalog.assert_not_called()

    def test_invalid_date_and_namespaces_are_rejected_before_spark(self):
        invalid_arguments = (
            ("20260230", "raw", None),
            ("20260320", "", None),
            ("20260320", "raw..nested", None),
            ("20260320", "raw", ""),
            ("20260320", "raw", ".analytics"),
        )
        for file_date, source_namespace, target_namespace in invalid_arguments:
            with (
                self.subTest(
                    file_date=file_date,
                    source_namespace=source_namespace,
                    target_namespace=target_namespace,
                ),
                patch("jobs.etls.consolidate.SparkCatalog") as catalog,
                self.assertRaises(ValueError),
            ):
                consolidate_module(
                    file_date,
                    self.module,
                    source_namespace=source_namespace,
                    target_namespace=target_namespace,
                )
            catalog.assert_not_called()

    def test_override_destination_collisions_are_rejected_before_spark(self):
        module = replace(
            self.module,
            consolidations=(
                *self.module.consolidations,
                ConsolidationDefinition(
                    "operaciones_titular",
                    ConsolidationTarget("other", "operaciones_titular"),
                ),
            ),
        )
        with (
            patch("jobs.etls.consolidate.SparkCatalog") as catalog,
            self.assertRaisesRegex(ValueError, "Duplicate consolidation destination"),
        ):
            consolidate_module("20260320", module, target_namespace="analytics")
        catalog.assert_not_called()

    def test_context_resolves_and_quotes_the_module_raw_mapping(self):
        module = replace(self.module, raw_tables={"DI001": "custom`operations"})
        context = ConsolidationContext(self.spark, module, "20260320", "staging.raw")
        self.assertIs(context.source("DI001"), self.spark.table.return_value)
        self.spark.table.assert_called_once_with(
            "`iceberg_catalog`.`staging`.`raw`.`custom``operations`"
        )
