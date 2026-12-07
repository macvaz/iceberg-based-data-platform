import unittest

from api.services.table_descriptions import TableDescriptionStore
from commons.datamodel.definitions import list_table_definitions


class TableDescriptionStoreTests(unittest.TestCase):
    def test_duckdb_round_trip_preserves_definition_metadata(self):
        definitions = list_table_definitions()
        store = TableDescriptionStore(definitions=definitions)

        self.assertEqual(store.list_table_definitions(), definitions)
        self.assertEqual(
            store.get_table_definition("aggregated_risk"),
            definitions[0],
        )

    def test_unknown_table_uses_existing_error_message(self):
        store = TableDescriptionStore(definitions=())

        with self.assertRaisesRegex(
            KeyError, "Unknown table definition: missing_table"
        ):
            store.get_table_definition("missing_table")


if __name__ == "__main__":
    unittest.main()
