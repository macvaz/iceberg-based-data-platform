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
            [definition.name for definition in definitions], ["aggregated_risk"]
        )
        self.assertTrue(
            all(definition.format == "iceberg" for definition in definitions)
        )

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

    def test_aggregated_risk_schema_exposes_business_key(self):
        definition = datamodel_module.get_table_definition("aggregated_risk")
        schema = definition.to_schema()

        self.assertEqual(schema.metadata[b"business_key"], b"holder_id,month")
        self.assertEqual(definition.records_per_business_key, 6)
        self.assertEqual(
            schema.field("holder_id").metadata[b"domain_expr"],
            b"ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN",
        )

    def test_arrow_schema_adapter_preserves_types_and_metadata(self):
        import pyarrow as pa

        definition = datamodel_module.get_table_definition("aggregated_risk")
        schema = definition.to_schema()

        self.assertIsInstance(schema, pa.Schema)
        self.assertEqual(schema.field("month").type, pa.int32())
        self.assertEqual(schema.field("date_time").type, pa.timestamp("us", tz="UTC"))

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

    def test_variable_width_column_requires_a_declared_length(self):
        column = definitions_module.ColumnDefinition("text", types_module.string())

        with self.assertRaisesRegex(ValueError, "needs a declared length"):
            _ = column.size_bytes


if __name__ == "__main__":
    unittest.main()
