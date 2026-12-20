import unittest

from commons.datamodel.definitions import FileField
from commons.datamodel.tables_from_file import tables_from_file
from commons.datamodel.types import int64, string


class TablesFromFileTests(unittest.TestCase):
    def test_creates_a_table_for_each_record_type(self):
        tables = tables_from_file(
            (
                FileField("A001", "1", "code", "X(04)", 1, 4),
                FileField("B001", "1", "count", "9(08)", 1, 8),
                FileField("A001", "2", "amount", "9(12)", 5, 12),
            ),
            table_description_prefix="Sample file",
            record_type_descriptions={"A001": "Header"},
        )

        self.assertEqual(
            [table.name for table in tables],
            ["A001", "B001"],
        )
        self.assertEqual(tables[0].description, "Sample file A001: Header")
        self.assertEqual(tables[1].description, "Sample file B001")
        self.assertEqual(
            [column.name for column in tables[0].columns],
            ["code", "amount"],
        )
        self.assertEqual(
            [column.dtype for column in tables[0].columns],
            [string(), int64()],
        )
        self.assertEqual(
            [column.length for column in tables[0].columns],
            [4, 12],
        )
        self.assertEqual(tables[0].columns[0].desc, "")
        self.assertNotIn("None", repr(tables[0]))
        self.assertEqual(FileField("A001", "1", "code", "X(04)", 1, 4).domain, ())


if __name__ == "__main__":
    unittest.main()
