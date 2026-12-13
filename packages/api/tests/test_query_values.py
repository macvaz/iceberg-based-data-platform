import datetime
import unittest

from api.queries.helpers import parse_column_value


class QueryValueTests(unittest.TestCase):
    def test_date_time_values_are_parsed_as_timestamps(self):
        value = parse_column_value("date_time", "2026-03-04T14:30")

        self.assertEqual(value, datetime.datetime(2026, 3, 4, 14, 30))


if __name__ == "__main__":
    unittest.main()
