import importlib
import unittest

definitions_module = importlib.import_module("commons.datamodel.definitions")
datamodel_module = importlib.import_module("commons.datamodel")


class DatamodelDefinitionsTests(unittest.TestCase):
    def test_list_table_definitions_returns_package_registry(self):
        self.assertIs(
            definitions_module.list_table_definitions(),
            datamodel_module.TABLE_DEFINITIONS,
        )

    def test_aggregated_risk_schema_exposes_business_key(self):
        definition = definitions_module.get_table_definition("aggregated_risk")

        self.assertEqual(
            definition.to_schema().metadata[b"business_key"], b"holder_id,month"
        )


if __name__ == "__main__":
    unittest.main()
