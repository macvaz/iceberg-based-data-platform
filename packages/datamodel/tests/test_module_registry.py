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


if __name__ == "__main__":
    unittest.main()
