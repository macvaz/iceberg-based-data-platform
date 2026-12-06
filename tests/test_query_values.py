import datetime
import unittest

from api.queries.base import QueryBase


class QueryValueTests(unittest.TestCase):
    def test_defaults_target_the_aggregated_risk_month_partition(self):
        args = QueryBase().build_parser().parse_args([])

        self.assertEqual(args.indexes, "month")
        self.assertEqual(args.values, "202603")

    def test_date_time_values_are_rendered_as_date_literals(self):
        query = QueryBase()
        value = query.parse_column_value("date_time", "2026-03-04")

        self.assertEqual(value, datetime.date(2026, 3, 4))
        self.assertEqual(
            query.build_lance_filter({"date_time": value}),
            "`date_time` = DATE '2026-03-04'",
        )


if __name__ == "__main__":
    unittest.main()
