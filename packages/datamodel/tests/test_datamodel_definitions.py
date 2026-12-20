import importlib
import unittest
from dataclasses import replace

definitions_module = importlib.import_module("commons.datamodel.definitions")
types_module = importlib.import_module("commons.datamodel.types")
datamodel_module = importlib.import_module("datamodel.registry")


class DatamodelDefinitionsTests(unittest.TestCase):
    def test_list_table_definitions_returns_package_registry(self):
        self.assertIs(
            datamodel_module.list_table_definitions(),
            datamodel_module.TABLE_DEFINITIONS,
        )

    def test_only_iceberg_definitions_are_registered(self):
        definitions = datamodel_module.list_table_definitions()

        self.assertEqual(
            [definition.name for definition in definitions],
            [
                "aggregated_risk",
                "validation_results",
                "DIB01",
                "DI001",
                "DI002",
                "DI003",
                "ZI990",
            ],
        )
        self.assertTrue(
            all(definition.format == "iceberg" for definition in definitions)
        )

    def test_di_and_zi_definitions_are_registered(self):
        for name in ("DIB01", "DI001", "DI002", "DI003", "ZI990"):
            with self.subTest(name=name):
                definition = datamodel_module.get_table_definition(name)
                self.assertEqual(definition.name, name)

    def test_table_format_defaults_to_iceberg(self):
        definition = definitions_module.TableDefinition(name="example", columns=())
        self.assertEqual(definition.format, "iceberg")

    def test_other_table_formats_are_rejected(self):
        definition = datamodel_module.get_table_definition("aggregated_risk")
        for table_format in ("lance", "parquet", "", "unsupported"):
            with (
                self.subTest(format=table_format),
                self.assertRaisesRegex(ValueError, "format must be 'iceberg'"),
            ):
                replace(definition, format=table_format)

    def test_aggregated_risk_definition_exposes_business_key_and_domain(self):
        definition = datamodel_module.get_table_definition("aggregated_risk")
        self.assertEqual(definition.records_per_business_key, 6)
        self.assertEqual(
            definition.business_key,
            ("codigo_titular", "fproceso"),
        )
        self.assertEqual(
            next(
                column.domain_expr
                for column in definition.columns
                if column.name == "codigo_titular"
            ),
            "ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN",
        )

    def test_definition_preserves_project_types_and_column_metadata(self):
        definition = datamodel_module.get_table_definition("aggregated_risk")
        columns = {column.name: column for column in definition.columns}
        self.assertEqual(columns["fproceso"].dtype, types_module.int32())
        self.assertEqual(
            columns["fecha_hora"].dtype,
            types_module.timestamp("us", timezone="UTC"),
        )
        self.assertEqual(columns["codigo_titular"].dtype, types_module.string())
        self.assertEqual(columns["tipo_producto"].name, "tipo_producto")
        self.assertFalse(hasattr(columns["tipo_producto"], "label"))

    def test_record_size_sums_column_widths(self):
        definition = datamodel_module.get_table_definition("aggregated_risk")

        self.assertEqual(definition.record_size_bytes, 121)

    def test_column_size_uses_type_width_or_declared_string_length(self):
        column_definition = definitions_module.ColumnDefinition

        self.assertEqual(
            column_definition("text", types_module.string(), length=7).size_bytes, 7
        )
        self.assertEqual(
            column_definition("flag", types_module.boolean()).size_bytes, 1
        )
        self.assertEqual(column_definition("small", types_module.int32()).size_bytes, 4)
        self.assertEqual(column_definition("large", types_module.int64()).size_bytes, 8)
        self.assertEqual(
            column_definition("timestamp", types_module.timestamp("us")).size_bytes, 8
        )

    def test_int32_column_accepts_optional_minimum_and_maximum(self):
        column = definitions_module.ColumnDefinition(
            "fproceso", types_module.int32(), min_value=201001, max_value=999912
        )

        self.assertEqual(column.min_value, 201001)
        self.assertEqual(column.max_value, 999912)

    def test_int32_bounds_are_validated(self):
        column_definition = definitions_module.ColumnDefinition

        for bounds in (
            {"min_value": True},
            {"max_value": 2**31},
            {"min_value": 3, "max_value": 2},
        ):
            with self.subTest(bounds=bounds), self.assertRaises(ValueError):
                column_definition("value", types_module.int32(), **bounds)

        with self.assertRaisesRegex(ValueError, "only supported for int32"):
            column_definition("value", types_module.int64(), min_value=0)

    def test_variable_width_column_requires_a_declared_length(self):
        column = definitions_module.ColumnDefinition("text", types_module.string())

        with self.assertRaisesRegex(ValueError, "needs a declared length"):
            _ = column.size_bytes

    def test_validation_results_definition_has_expected_fields(self):
        definition = datamodel_module.get_table_definition("validation_results")

        self.assertEqual(
            [column.name for column in definition.columns],
            ["fproceso", "codigo_titular", "validaciones_incumplidas"],
        )
        self.assertEqual(definition.business_key, ("fproceso", "codigo_titular"))
        self.assertEqual(definition.partition_columns, ("fproceso",))
        self.assertEqual(
            definition.columns[2].dtype,
            types_module.array(types_module.string()),
        )


if __name__ == "__main__":
    unittest.main()
