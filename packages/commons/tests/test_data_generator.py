import unittest

from commons.data_generator import format_fixed_width_record
from commons.datamodel.definitions import FileField


class DataGeneratorTests(unittest.TestCase):
    def test_formats_fixed_width_fields_by_pic_type_and_position(self):
        fields = (
            FileField("R", "2", "amount", "9(3)", 4, 3),
            FileField("R", "1", "name", "X(3)", 1, 3),
        )

        record = format_fixed_width_record(
            fields, "R", {"name": "AB", "amount": "7"}
        )

        self.assertEqual(record, "AB 007")
        self.assertEqual(len(record), 6)

    def test_fixed_width_formatter_rejects_invalid_values(self):
        fields = (FileField("R", "1", "amount", "9(2)", 1, 2),)

        with self.assertRaisesRegex(ValueError, "must be digits"):
            format_fixed_width_record(fields, "R", {"amount": "1A"})

        with self.assertRaisesRegex(ValueError, "missing values"):
            format_fixed_width_record(fields, "R", {})

    def test_fixed_width_formatter_uses_and_pads_fixed_values(self):
        fields = (
            FileField("R", "1", "kind", "X(4)", 1, 4, fixed_value="AB"),
            FileField("R", "2", "name", "X(3)", 5, 3),
        )

        record = format_fixed_width_record(fields, "R", {"name": "X"})

        self.assertEqual(record, "AB  X  ")

    def test_fixed_width_formatter_allows_explicit_value_to_override_fixed_value(self):
        fields = (
            FileField("R", "1", "kind", "X(2)", 1, 2, fixed_value="AB"),
        )

        record = format_fixed_width_record(fields, "R", {"kind": "Z"})

        self.assertEqual(record, "Z ")
