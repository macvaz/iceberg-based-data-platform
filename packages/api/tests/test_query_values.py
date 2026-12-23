import datetime
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from api.queries.helpers import parse_column_value


class QueryValueTests(unittest.TestCase):
    def test_fecha_hora_values_are_parsed_as_timestamps(self):
        value = parse_column_value("operaciones_titular", "fecha_hora", "2026-03-04T14:30")

        self.assertEqual(value, datetime.datetime(2026, 3, 4, 14, 30))

    def test_uses_the_passed_table_definition(self):
        definition = SimpleNamespace(
            columns=[
                SimpleNamespace(
                    name="custom_timestamp",
                    dtype=SimpleNamespace(kind="timestamp"),
                )
            ]
        )
        with patch(
            "api.queries.helpers.get_table_definition", return_value=definition
        ) as get_definition:
            value = parse_column_value(
                "custom_table", "custom_timestamp", "2026-03-04T14:30"
            )

        get_definition.assert_called_once_with("custom_table")
        self.assertEqual(value, datetime.datetime(2026, 3, 4, 14, 30))


if __name__ == "__main__":
    unittest.main()
