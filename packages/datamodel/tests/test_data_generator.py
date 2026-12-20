import datetime
import re
import unittest

from commons.data_generator import generate_table
from datamodel.registry import get_table_definition
from datamodel.tables.aggregated_risk.constants import (
    FECHA_HORA,
    IDENTIFICADOR_TITULAR,
)


class RegisteredTableDataGeneratorTests(unittest.TestCase):
    def test_registered_definition_can_generate_default_synthetic_values(self):

        definition = get_table_definition("aggregated_risk")

        table = generate_table(definition, row_count=10, seed=11)

        row_count = len(table[IDENTIFICADOR_TITULAR])

        self.assertGreaterEqual(row_count, 10)

        self.assertLessEqual(row_count, 17)
        self.assertEqual(set(table), {column.name for column in definition.columns})

        key_counts = {}

        for titular, fproceso in zip(
            table[IDENTIFICADOR_TITULAR],
            table["fproceso"],
        ):
            key = (titular, fproceso)

            key_counts[key] = key_counts.get(key, 0) + 1

        self.assertTrue(all(4 <= count <= 8 for count in key_counts.values()))

        holder_ids = table[IDENTIFICADOR_TITULAR]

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
                for value in table[FECHA_HORA]
            )
        )

        self.assertTrue(
            any(value.hour != 0 for value in table[FECHA_HORA])
        )

    def test_aggregated_risk_declares_fproceso_partition(self):

        definition = get_table_definition("aggregated_risk")

        self.assertEqual(definition.partition_columns, ("fproceso",))

    def test_partitioned_defaults_keep_fproceso_and_timestamp_consistent(self):

        definition = get_table_definition("aggregated_risk")

        table = generate_table(
            definition,
            field_values={"fproceso": (202603,)},
            row_count=20,
            seed=11,
        )

        self.assertEqual(set(table["fproceso"]), {202603})

        self.assertTrue(
            all(
                value.year == 2026 and value.month == 3
                for value in table[FECHA_HORA]
            )
        )
