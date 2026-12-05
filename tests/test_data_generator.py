import datetime
import unittest

import pyarrow as pa

from commons.data_generator import generate_table


class GenerateTableTests(unittest.TestCase):
    def test_generates_rows_with_values_from_each_field_domain(self):
        schema = pa.schema(
            [
                pa.field("status", pa.string(), nullable=False),
                pa.field("amount", pa.int64(), nullable=True),
                pa.field("date", pa.date32(), nullable=False),
            ]
        )

        table = generate_table(
            schema,
            {
                "status": ("ok", "failed"),
                "amount": (1, 2, None),
                "date": (datetime.date(2026, 12, 1),),
            },
            row_count=20,
            seed=7,
        )

        self.assertEqual(table.num_rows, 20)
        self.assertTrue(table.schema.equals(schema))
        self.assertTrue(set(table.column("status").to_pylist()) <= {"ok", "failed"})
        self.assertTrue(set(table.column("amount").to_pylist()) <= {1, 2, None})

    def test_accepts_code_enum_as_field_domain(self):
        from commons.datamodel.aggregated_risk.domain import RiskType

        schema = pa.schema([pa.field("risk_type", pa.string(), nullable=False)])
        table = generate_table(
            schema,
            {"risk_type": RiskType},
            row_count=10,
            seed=3,
        )

        self.assertTrue(set(table.column("risk_type").to_pylist()) <= set(RiskType.codes()))

    def test_rejects_missing_field_domain(self):
        schema = pa.schema([pa.field("value", pa.int64())])

        with self.assertRaisesRegex(ValueError, "Missing field domains"):
            generate_table(schema, {}, row_count=1)

    def test_rejects_unknown_field_domain(self):
        schema = pa.schema([pa.field("value", pa.int64())])

        with self.assertRaisesRegex(ValueError, "Unknown field domains"):
            generate_table(schema, {"value": [1], "extra": [1]}, row_count=1)


if __name__ == "__main__":
    unittest.main()
