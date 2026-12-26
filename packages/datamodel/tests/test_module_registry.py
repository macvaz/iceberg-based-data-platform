import unittest

from datamodel.modules.registry import get_module_definition


class ModuleRegistryTests(unittest.TestCase):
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
