import datetime
import unittest

from api.queries.base import QueryBase


class QueryValueTests(unittest.TestCase):
    def test_defaults_target_the_aggregated_risk_month_partition(self):
        args = QueryBase().build_parser().parse_args([])

        self.assertEqual(args.indexes, "month")
        self.assertEqual(args.values, "202603")

    def test_date_time_values_are_parsed_as_timestamps(self):
        query = QueryBase()
        value = query.parse_column_value("date_time", "2026-03-04T14:30")

        self.assertEqual(value, datetime.datetime(2026, 3, 4, 14, 30))

    def test_parser_accepts_iceberg_tables(self):
        args = QueryBase().build_parser().parse_args(["--iceberg"])
        self.assertEqual(args.iceberg, "aggregated_risk")


if __name__ == "__main__":
    unittest.main()
