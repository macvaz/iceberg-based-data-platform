import importlib
import unittest
from dataclasses import replace

definitions_module = importlib.import_module("commons.datamodel.definitions")
types_module = importlib.import_module("commons.datamodel.types")
datamodel_module = importlib.import_module("datamodel.tables.registry")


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
                "riesgo_agregado",
                "riesgo_detallado",
                "resultado_validaciones",
                "DI001",
                "DI002",
                "DI003",
            ],
        )
        self.assertTrue(
            all(definition.format == "iceberg" for definition in definitions)
        )

    def test_unknown_table_has_a_clear_error(self):
        with self.assertRaisesRegex(KeyError, "Unknown table definition: missing"):
            datamodel_module.get_table_definition("missing")

    def test_yaml_namespaces_share_the_registered_definitions(self):
        namespaced = datamodel_module.list_table_definitions_by_namespace()

        self.assertEqual(
            [(namespace, definition.name) for namespace, definition in namespaced],
            [
                ("exposed", "riesgo_agregado"),
                ("exposed", "riesgo_detallado"),
                ("modeled", "resultado_validaciones"),
                ("raw", "DI001"),
                ("raw", "DI002"),
                ("raw", "DI003"),
            ],
        )
        for _, definition in namespaced:
            self.assertIs(
                definition, datamodel_module.get_table_definition(definition.name)
            )

    def test_yaml_domains_resolve_to_shared_domain_definitions(self):
        domains = importlib.import_module("datamodel.domains").DOMAIN_OPTIONS["cirbe"]
        definition = datamodel_module.get_table_definition("riesgo_agregado")
        columns = {column.name: column for column in definition.columns}

        self.assertIs(columns["moneda"].domain, domains["MONEDAS_VALORES"])
        self.assertIs(
            columns["tipo_producto"].domain, domains["TIPO_DE_PRODUCTO_VALORES"]
        )
        self.assertIs(
            columns["cobertura_garantia_real"].domain,
            columns["cobertura_garantia_personal"].domain,
        )

    def test_di_definitions_are_registered(self):
        for name in ("DI001", "DI002", "DI003"):
            with self.subTest(name=name):
                definition = datamodel_module.get_table_definition(name)
                self.assertEqual(definition.name, name)

    def test_table_format_defaults_to_iceberg(self):
        definition = definitions_module.TableDefinition(name="example", columns=())
        self.assertEqual(definition.format, "iceberg")

    def test_relationships_default_to_empty(self):
        definition = definitions_module.TableDefinition(name="example", columns=())

        self.assertEqual(definition.relationships, ())

    def test_join_field_accepts_same_or_different_column_names(self):
        target = definitions_module.RelationshipTarget(
            table="example",
            join_fields=("entity_id", ("source_id", "target_id")),
        )

        self.assertEqual(target.join_fields, ("entity_id", ("source_id", "target_id")))

    def test_join_fields_must_be_names_or_pairs(self):
        with self.assertRaisesRegex(ValueError, "Join fields must be"):
            definitions_module.RelationshipTarget(
                table="example", join_fields=(("source_id",),)
            )

    def test_raw_relationships_reuse_operation_business_key(self):
        operation_key = datamodel_module.get_table_definition("DI001").business_key
        for table_name in ("DI001", "DI002", "DI003"):
            definition = datamodel_module.get_table_definition(table_name)
            with self.subTest(table=table_name):
                self.assertEqual(
                    definition.relationships[0].targets[0].join_fields,
                    operation_key,
                )

    def test_di002_and_di003_reuse_holder_level_business_key(self):
        holder_key = (
            "codigo_entidad",
            "proceso",
            "codigo_operacion",
            "codigo_titular_riesgo",
        )

        for table_name in ("DI002", "DI003"):
            with self.subTest(table=table_name):
                self.assertEqual(
                    datamodel_module.get_table_definition(table_name).business_key,
                    holder_key,
                )

    def test_other_table_formats_are_rejected(self):
        definition = datamodel_module.get_table_definition("riesgo_agregado")
        for table_format in ("lance", "parquet", "", "unsupported"):
            with (
                self.subTest(format=table_format),
                self.assertRaisesRegex(ValueError, "format must be 'iceberg'"),
            ):
                replace(definition, format=table_format)

    def test_riesgo_agregado_definition_exposes_business_key_and_domain(self):
        definition = datamodel_module.get_table_definition("riesgo_agregado")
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

    def test_detailed_risk_contains_only_validated_risk(self):
        definition = datamodel_module.get_table_definition("riesgo_detallado")
        self.assertEqual(
            definition.business_key,
            ("codigo_titular", "fproceso", "codigo_operacion", "entidad"),
        )
        self.assertEqual(definition.records_per_business_key, 6)
        self.assertEqual(
            definition.partition_columns,
            datamodel_module.get_table_definition("riesgo_agregado").partition_columns,
        )
        columns = {column.name: column for column in definition.columns}
        self.assertNotIn("validaciones_incumplidas", columns)
        for name in (*definition.business_key, "riesgo_directo_dispuesto_total"):
            self.assertFalse(columns[name].nullable)
        for column in datamodel_module.get_table_definition("riesgo_agregado").columns:
            self.assertEqual(columns[column.name], column)

    def test_definition_preserves_project_types_and_column_metadata(self):
        definition = datamodel_module.get_table_definition("riesgo_agregado")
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
        definition = datamodel_module.get_table_definition("riesgo_agregado")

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

    def test_resultado_validaciones_definition_has_expected_fields(self):
        definition = datamodel_module.get_table_definition("resultado_validaciones")

        self.assertEqual(
            [column.name for column in definition.columns],
            [
                "fproceso",
                "entidad",
                "codigo_operacion",
                "codigo_titular",
                "validaciones_incumplidas",
            ],
        )
        self.assertEqual(
            definition.business_key,
            ("fproceso", "entidad", "codigo_operacion", "codigo_titular"),
        )
        self.assertTrue(definition.columns[3].nullable)
        self.assertEqual(definition.partition_columns, ("fproceso",))
        self.assertEqual(
            definition.columns[4].dtype,
            types_module.array(types_module.string()),
        )


if __name__ == "__main__":
    unittest.main()
