import unittest

from jobs.validations.engine.record_level import split_record_level
from pyspark.sql import SparkSession


class RecordLevelValidationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("record-level-validation-tests")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_record_failures_include_all_violated_ids_including_nulls(self):
        frame = self.spark.createDataFrame(
            [(1, 5), (2, -1), (3, None)], "id int, amount int"
        )
        valid, failed = split_record_level(
            frame,
            "DI002",
            [
                ("RL001", "T(DI002).amount > 0"),
                ("RL002", "T(DI002).amount > 2"),
                ("OTHER", "T(DI003).amount > 0"),
            ],
        )
        self.assertEqual([row.id for row in valid.collect()], [1])
        self.assertNotIn("validaciones_incumplidas", valid.columns)
        self.assertEqual(
            {row.id: row.validaciones_incumplidas for row in failed.collect()},
            {2: ["RL001", "RL002"], 3: ["RL001", "RL002"]},
        )

    def test_record_type_without_rules_has_no_failures(self):
        frame = self.spark.createDataFrame([(1,)], ["id"])
        valid, failed = split_record_level(frame, "DI001", [])
        self.assertEqual(valid.count(), 1)
        self.assertEqual(failed.count(), 0)
        self.assertIn("validaciones_incumplidas", failed.columns)
