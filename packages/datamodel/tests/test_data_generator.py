import datetime
import re
import unittest

from commons.data_generator import generate_table
from datamodel.registry import get_table_definition


class RegisteredTableDataGeneratorTests(unittest.TestCase):
    def test_registered_definition_can_generate_default_synthetic_values(self):

        definition = get_table_definition("aggregated_risk")

        table = generate_table(definition, row_count=10, seed=11)

        self.assertGreaterEqual(table.num_rows, 10)

        self.assertLessEqual(table.num_rows, 17)

        self.assertTrue(table.schema.equals(definition.to_schema()))

        key_counts = {}

        for holder_id, month in zip(
            table.column("holder_id").to_pylist(),
            table.column("month").to_pylist(),
        ):
            key = (holder_id, month)

            key_counts[key] = key_counts.get(key, 0) + 1

        self.assertTrue(all(4 <= count <= 8 for count in key_counts.values()))

        holder_ids = table.column("holder_id").to_pylist()

        self.assertTrue(
            all(
                re.fullmatch(
                    r"ES\d{8}[A-Z]|ES[A-Z]\d{8}|US\d{9}",
                    value,
                )
                for value in holder_ids
            )
        )

        self.assertTrue(
            all(
                isinstance(value, datetime.datetime)
                for value in table.column("date_time").to_pylist()
            )
        )

        self.assertTrue(
            any(value.hour != 0 for value in table.column("date_time").to_pylist())
        )

    def test_aggregated_risk_declares_month_partition(self):

        definition = get_table_definition("aggregated_risk")

        self.assertEqual(definition.partition_columns, ("month",))

    def test_partitioned_defaults_keep_month_and_date_time_consistent(self):

        definition = get_table_definition("aggregated_risk")

        table = generate_table(
            definition,
            field_values={"month": (202603,)},
            row_count=20,
            seed=11,
        )

        self.assertEqual(set(table.column("month").to_pylist()), {202603})

        self.assertTrue(
            all(
                value.year == 2026 and value.month == 3
                for value in table.column("date_time").to_pylist()
            )
        )
