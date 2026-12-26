import json
import unittest

from api.services.table_descriptions import (
    TableDescriptionStore,
    _deserialize_definition,
    _serialize_definition,
)
from commons.datamodel.types import DataType
from datamodel.tables.registry import list_table_definitions


class TableDescriptionStoreTests(unittest.TestCase):
    def test_duckdb_round_trip_preserves_definition_metadata(self):
        definitions = list_table_definitions()
        store = TableDescriptionStore(definitions=definitions)

        self.assertEqual(store.list_table_definitions(), definitions)
        for definition in definitions:
            with self.subTest(table=definition.name):
                self.assertEqual(
                    store.get_table_definition(definition.name),
                    definition,
                )

    def test_unknown_table_uses_existing_error_message(self):
        store = TableDescriptionStore(definitions=())

        with self.assertRaisesRegex(
            KeyError, "Unknown table definition: missing_table"
        ):
            store.get_table_definition("missing_table")

    def test_serialization_preserves_relationships(self):
        definition = next(
            definition
            for definition in list_table_definitions()
            if definition.relationships
        )

        serialized = json.loads(_serialize_definition(definition))
        restored = _deserialize_definition(json.dumps(serialized))

        self.assertEqual(restored.relationships, definition.relationships)
        self.assertTrue(serialized["relationships"])
        self.assertEqual(restored, definition)

    def test_serialization_preserves_domain_references(self):
        definition = next(
            definition
            for definition in list_table_definitions()
            if definition.name == "gtr21"
        )

        serialized = json.loads(_serialize_definition(definition))
        restored = _deserialize_definition(json.dumps(serialized))

        domain_ref_columns = {
            column.name: column.domain_ref
            for column in definition.columns
            if column.domain_ref
        }
        self.assertTrue(domain_ref_columns)
        self.assertEqual(
            {
                column["name"]: column["domain_ref"]
                for column in serialized["columns"]
                if column.get("domain_ref")
            },
            domain_ref_columns,
        )
        self.assertEqual(restored, definition)

    def test_deserialization_defaults_missing_relationships_to_empty(self):
        payload = {
            "name": "legacy",
            "description": "",
            "format": "iceberg",
            "business_key": [],
            "records_per_business_key": None,
            "partition_columns": [],
            "columns": [],
        }

        self.assertEqual(_deserialize_definition(json.dumps(payload)).relationships, ())

    def test_serialization_uses_structured_project_types(self):
        definition = next(
            definition
            for definition in list_table_definitions()
            if definition.name == "operaciones_titular"
        )

        serialized = json.loads(_serialize_definition(definition))
        restored = _deserialize_definition(json.dumps(serialized))

        self.assertNotIn("label", serialized["columns"][0])
        self.assertEqual(restored, definition)

    def test_deserialization_accepts_legacy_type_strings(self):
        payload = {
            "name": "legacy",
            "description": "",
            "format": "iceberg",
            "business_key": [],
            "records_per_business_key": None,
            "partition_columns": [],
            "columns": [
                {
                    "name": "id",
                    "dtype": "int64",
                    "nullable": False,
                    "desc": "",
                    "length": None,
                    "label": "Legacy label",
                    "domain": [],
                    "domain_expr": "",
                },
                {
                    "name": "created_at",
                    "dtype": "timestamp[us, tz=UTC]",
                    "nullable": False,
                    "desc": "",
                    "length": None,
                    "domain": [],
                    "domain_expr": "",
                },
            ],
        }

        restored = _deserialize_definition(json.dumps(payload))

        self.assertEqual(restored.columns[0].dtype, DataType("integer", bit_width=64))
        self.assertEqual(
            restored.columns[1].dtype,
            DataType("timestamp", unit="us", timezone="UTC"),
        )
        self.assertFalse(hasattr(restored.columns[0], "label"))


if __name__ == "__main__":
    unittest.main()
