import tempfile
import unittest
from importlib.resources import files
from pathlib import Path

import yaml
from datamodel.modules.registry import (
    ConsolidationDefinition,
    ConsolidationTarget,
    _load_module,
    get_module_definition,
)


class ModuleRegistryTests(unittest.TestCase):
    def test_module_i_declares_its_datamart_plugin(self):
        self.assertEqual(
            get_module_definition("module_i").consolidations,
            (
                ConsolidationDefinition(
                    plugin="operaciones_titular",
                    target=ConsolidationTarget("exposed", "operaciones_titular"),
                ),
            ),
        )
        self.assertEqual(get_module_definition("module_a1").consolidations, ())

    def test_consolidation_metadata_is_validated(self):
        valid = {
            "plugin": "operaciones_titular",
            "target": {"namespace": "exposed", "table": "operaciones_titular"},
        }
        for value in (
            None,
            {},
            [None],
            [{}],
            [{**valid, "plugin": ""}],
            [{**valid, "target": "exposed.operaciones_titular"}],
            [{**valid, "target": {"namespace": "", "table": "operaciones_titular"}}],
            [{**valid, "target": {"namespace": "raw", "table": "operaciones_titular"}}],
            [{**valid, "target": {"namespace": "exposed", "table": "missing"}}],
            [valid, valid],
        ):
            with self.subTest(value=value), tempfile.TemporaryDirectory() as directory:
                data = self._module_yaml()
                data["module"]["consolidations"] = value
                resource = Path(directory) / "module_custom.yml"
                resource.write_text(yaml.safe_dump(data), encoding="utf-8")
                with self.assertRaises(ValueError):
                    _load_module(resource)

    def test_consolidations_are_loaded_from_yaml(self):
        data = self._module_yaml()
        data["module"]["consolidations"] = [
            {
                "plugin": "operaciones_titular",
                "target": {"namespace": "exposed", "table": "operaciones_titular"},
            }
        ]
        with tempfile.TemporaryDirectory() as directory:
            resource = Path(directory) / "module_custom.yml"
            resource.write_text(yaml.safe_dump(data), encoding="utf-8")
            definition = _load_module(resource).consolidations[0]
        self.assertEqual(definition.plugin, "operaciones_titular")
        self.assertEqual(definition.target.namespace, "exposed")
        self.assertEqual(definition.target.table, "operaciones_titular")

    @staticmethod
    def _module_yaml():
        resource = files("datamodel.modules").joinpath("gtr", "module_a1.yml")
        return yaml.safe_load(resource.read_text(encoding="utf-8"))

    def test_raw_tables_are_loaded_from_module_yaml(self):
        self.assertEqual(
            get_module_definition("module_i").raw_tables,
            {"DI001": "di001", "DI002": "di002", "DI003": "di003"},
        )
        self.assertEqual(get_module_definition("module_a1").raw_tables, {"21": "gtr21"})

    def test_raw_table_mapping_is_not_inferred_from_record_type(self):
        data = self._module_yaml()
        data["module"]["raw_tables"] = {"21": "di001"}
        with tempfile.TemporaryDirectory() as directory:
            resource = Path(directory) / "module_custom.yml"
            resource.write_text(yaml.safe_dump(data), encoding="utf-8")
            self.assertEqual(_load_module(resource).raw_tables, {"21": "di001"})

    def test_raw_table_metadata_is_required(self):
        data = self._module_yaml()
        del data["module"]["raw_tables"]
        with tempfile.TemporaryDirectory() as directory:
            resource = Path(directory) / "module_custom.yml"
            resource.write_text(yaml.safe_dump(data), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "raw_tables"):
                _load_module(resource)

    def test_invalid_raw_table_metadata_is_rejected(self):
        invalid_mappings = (
            None,
            [],
            {},
            ["gtr21"],
            {21: "gtr21"},
            {"21": ""},
            {"21": 123},
            {"22": "gtr21"},
            {"21": "gtr21", "22": "gtr21"},
            {"21": "missing_table"},
            {"21": "operaciones_titular"},
        )
        with tempfile.TemporaryDirectory() as directory:
            resource = Path(directory) / "module_custom.yml"
            for mapping in invalid_mappings:
                with self.subTest(mapping=mapping):
                    data = self._module_yaml()
                    data["module"]["raw_tables"] = mapping
                    resource.write_text(yaml.safe_dump(data), encoding="utf-8")
                    with self.assertRaisesRegex(ValueError, "raw_tables"):
                        _load_module(resource)

    def test_module_name_is_exposed_as_display_name(self):
        crg_module = get_module_definition("module_i")
        gtr_module = get_module_definition("module_a1")

        self.assertEqual(crg_module.name, "module_i")
        self.assertEqual(crg_module.display_name, "Modulo_I")
        self.assertEqual(gtr_module.name, "module_a1")
        self.assertEqual(gtr_module.display_name, "Modulo_A1")

    def test_a1_reserved_fields_use_empty_domain_expression(self):
        gtr_module = get_module_definition("module_a1")
        reserved_fields = [
            field
            for field in gtr_module.fields
            if "reservado" in field.field_name.lower()
        ]

        self.assertTrue(reserved_fields)
        for field in reserved_fields:
            with self.subTest(field=field.field_name):
                self.assertEqual(field.domain_expr, "EMPTY")
                self.assertIsNone(field.fixed_value)


if __name__ == "__main__":
    unittest.main()
