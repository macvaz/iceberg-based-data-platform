import unittest
from unittest.mock import Mock, patch

from datamodel.files.crg.module_i import (
    MODULE_I_DETAIL_RECORD_TYPES,
    MODULE_I_FIELDS,
)
from jobs.data_generator import generate_fixed_width_file
from jobs.data_generator.fixed_width import _module_i_dataframe
from pyspark.sql import SparkSession


class FixedWidthGeneratorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("fixed-width-generator-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    def test_generates_ordered_fixed_width_records_with_spark(self):
        frame = _module_i_dataframe(
            self.spark,
            {record_type: 1 for record_type in MODULE_I_DETAIL_RECORD_TYPES},
            seed=1,
            entity="1234",
        )
        rows = frame.orderBy("sequence").collect()
        lines = [row.value for row in rows]

        self.assertEqual(
            [line[:5] for line in lines],
            ["DI000", "DIB01", "DI001", "DI002", "DI003", "ZI990"],
        )
        self.assertTrue(all(len(line) == 500 for line in lines))
        self.assertEqual(
            lines,
            [
                row.value
                for row in _module_i_dataframe(
                    self.spark,
                    {record_type: 1 for record_type in MODULE_I_DETAIL_RECORD_TYPES},
                    seed=1,
                    entity="1234",
                )
                .orderBy("sequence")
                .collect()
            ],
        )

    def test_declared_domains_and_numeric_fields_are_formatted(self):
        counts = {record_type: 0 for record_type in MODULE_I_DETAIL_RECORD_TYPES}
        counts.update({"DI001": 1, "DI002": 1, "DI003": 1})
        rows = _module_i_dataframe(self.spark, counts, seed=11, entity="1234").collect()

        for row in rows:
            line = row.value
            record_type = line[:5]
            if record_type not in {"DI001", "DI002", "DI003"}:
                continue
            for field in MODULE_I_FIELDS:
                if field.record_type != record_type:
                    continue
                value = line[field.start_position - 1 : field.end_position]
                with self.subTest(record_type=record_type, field=field.field_name):
                    if field.domain:
                        self.assertIn(
                            value.strip(),
                            tuple(domain_value.code for domain_value in field.domain),
                        )
                    elif field.domain_expr:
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
                        self.assertRegex(value.strip(), regex)
                    elif field.field_format.startswith("9"):
                        self.assertRegex(value, r"^\d+$")

    def test_million_record_counts_use_a_compact_spark_range(self):
        counts = {"DI002": 1_000_000, "DI003": 1_000_000}

        frame = _module_i_dataframe(self.spark, counts, seed=7, entity="1234")

        self.assertEqual(frame.count(), 2_000_002)
        self.assertEqual(
            [row.value[:5] for row in frame.orderBy("sequence").limit(3).collect()],
            ["DI000", "DI002", "DI002"],
        )

    @patch("jobs.data_generator.fixed_width.required_env")
    @patch("jobs.data_generator.fixed_width._module_i_dataframe")
    def test_writes_a_single_ordered_staging_file(
        self, module_i_dataframe, required_env
    ):
        required_env.return_value = "lakehouse"
        dataframe = Mock()
        module_i_dataframe.return_value = dataframe
        ordered = dataframe.orderBy.return_value
        coalesced = ordered.coalesce.return_value
        selected = coalesced.select.return_value
        writer = selected.write.mode.return_value

        destination = generate_fixed_width_file(
            "I",
            entity="1234",
            risk_records=5,
            detail_counts={"DI001": 2},
            seed=1,
            spark=Mock(),
        )

        module_i_dataframe.assert_called_once_with(
            unittest.mock.ANY,
            {
                "DIB01": 0,
                "DI001": 2,
                "DI002": 5,
                "DI003": 5,
            },
            1,
            "1234",
        )
        dataframe.orderBy.assert_called_once_with("sequence")
        ordered.coalesce.assert_called_once_with(1)
        coalesced.select.assert_called_once_with("value")
        selected.write.mode.assert_called_once_with("overwrite")
        writer.text.assert_called_once_with(
            "s3a://lakehouse/staging/input/entidad/1234/modulo_i.txt"
        )
        self.assertEqual(
            destination, "s3://lakehouse/staging/input/entidad/1234/modulo_i.txt"
        )

    def test_rejects_invalid_detail_counts(self):
        with self.assertRaisesRegex(ValueError, "Unknown Module I detail"):
            generate_fixed_width_file(
                "unused", entity="1234", detail_counts={"DI000": 1}
            )
        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            generate_fixed_width_file(
                "unused", entity="1234", detail_counts={"DI001": -1}
            )

    def test_rejects_a_local_path_as_the_output_name(self):
        with self.assertRaisesRegex(ValueError, "must be a name"):
            generate_fixed_width_file("/tmp/module-i", entity="1234", spark=Mock())

    def test_entity_is_written_to_di000_and_risk_count_is_shared(self):
        counts = {
            "DIB01": 0,
            "DI001": 0,
            "DI002": 2,
            "DI003": 2,
        }
        rows = _module_i_dataframe(
            self.spark, counts, seed=1, entity="AB12"
        ).orderBy("sequence").collect()

        self.assertEqual(rows[0].value[22:26], "AB12")
        self.assertEqual(
            [row.value[:5] for row in rows],
            ["DI000", "DI002", "DI002", "DI003", "DI003", "ZI990"],
        )

    def test_risk_records_sets_both_risk_detail_counts(self):
        from jobs.data_generator.fixed_width import _validated_detail_counts

        self.assertEqual(
            _validated_detail_counts({"DI001": 3}, risk_records=2),
            {"DIB01": 0, "DI001": 3, "DI002": 2, "DI003": 2},
        )

    def test_rejects_separate_risk_record_counts(self):
        with self.assertRaisesRegex(ValueError, "risk_records"):
            generate_fixed_width_file(
                "unused", entity="1234", detail_counts={"DI002": 1}
            )


if __name__ == "__main__":
    unittest.main()
