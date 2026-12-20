import random
import unittest
from unittest.mock import Mock, patch

from datamodel.files.crg.module_i import MODULE_I_FIELDS
from jobs.data_generator import generate_fixed_width_file
from jobs.data_generator.fixed_width import _random_record_values


class FixedWidthGeneratorTests(unittest.TestCase):
    def setUp(self):
        self.spark = Mock()
        self.dataframe = self.spark.createDataFrame.return_value
        self.dataframe.orderBy.return_value = self.dataframe
        self.dataframe.coalesce.return_value = self.dataframe
        self.dataframe.select.return_value = self.dataframe
        self.dataframe.write.mode.return_value = self.dataframe.write

    @patch("jobs.data_generator.fixed_width.required_env")
    def test_generates_ordered_records_and_writes_to_staging_with_spark(
        self, required_env
    ):
        required_env.return_value = "lakehouse"

        destination = generate_fixed_width_file(
            "module-i.txt", seed=1, spark=self.spark
        )

        rows = self.spark.createDataFrame.call_args.args[0]
        schema = self.spark.createDataFrame.call_args.kwargs["schema"]
        lines = [line for _, line in rows]
        self.assertEqual(
            [line[:5] for line in lines],
            ["DI000", "DIB01", "DI001", "DI002", "DI003", "ZI990"],
        )
        self.assertTrue(all(len(line) == 500 for line in lines))
        self.assertEqual(schema, ("sequence", "value"))
        self.dataframe.orderBy.assert_called_once_with("sequence")
        self.dataframe.coalesce.assert_called_once_with(1)
        self.dataframe.select.assert_called_once_with("value")
        self.dataframe.write.mode.assert_called_once_with("overwrite")
        self.dataframe.write.text.assert_called_once_with(
            "s3a://lakehouse/staging/module-i.txt"
        )
        self.assertEqual(destination, "s3://lakehouse/staging/module-i.txt")
        self.assertFalse(hasattr(self.spark, "sparkContext"))

    def test_record_codes_come_from_aggregated_risk_domains(self):
        for record_type in ("DI001", "DI002", "DI003"):
            values = _random_record_values(record_type, random.Random(11))
            fields = [
                field
                for field in MODULE_I_FIELDS
                if field.record_type == record_type
                and (field.domain or field.domain_expr)
            ]
            for field in fields:
                with self.subTest(record_type=record_type, field=field.field_name):
                    if field.domain:
                        self.assertIn(
                            values[field.field_name],
                            tuple(domain_value.code for domain_value in field.domain),
                        )
                    else:
                        regex = (
                            "^(?:"
                            + "|".join(
                                pattern.strip()
                                .replace("N", r"\d")
                                .replace("L", "[A-Z]")
                                for pattern in field.domain_expr.split("||")
                            )
                            + ")$"
                        )
                        self.assertRegex(values[field.field_name], regex)

        for record_type in ("DI002", "DI003"):
            with self.subTest(record_type=record_type):
                values = _random_record_values(record_type, random.Random(11))
                amount_field = (
                    "directo_dispuesto_total"
                    if record_type == "DI002"
                    else "indirecto_dispuesto_total"
                )
                self.assertRegex(values[amount_field], r"^\d{12}$")

    @patch("jobs.data_generator.fixed_width.required_env")
    def test_detail_counts_control_record_composition(
        self, required_env
    ):
        required_env.return_value = "lakehouse"

        generate_fixed_width_file(
            "module-i.txt",
            detail_counts={"DI001": 2, "DI003": 1},
            seed=5,
            spark=self.spark,
        )
        rows = self.spark.createDataFrame.call_args.args[0]
        lines = [line for _, line in rows]

        self.assertEqual(
            [line[:5] for line in lines],
            ["DI000", "DI001", "DI001", "DI003", "ZI990"],
        )
        self.assertTrue(all(len(line) == 500 for line in lines))

    def test_rejects_invalid_detail_counts(self):
        with self.assertRaisesRegex(ValueError, "Unknown Module I detail"):
            generate_fixed_width_file("unused.txt", detail_counts={"DI000": 1})
        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            generate_fixed_width_file("unused.txt", detail_counts={"DI001": -1})

    def test_rejects_a_local_path_as_the_output_name(self):
        with self.assertRaisesRegex(ValueError, "must be a filename"):
            generate_fixed_width_file("/tmp/module-i.txt", spark=self.spark)


if __name__ == "__main__":
    unittest.main()
