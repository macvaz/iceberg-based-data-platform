import unittest
from unittest.mock import Mock, patch

from jobs.validations.engine.execution import _run_rules
from jobs.validations.engine.persistence import store_detailed_failures
from jobs.validations.engine.record_level import split_record_level
from pyspark.sql import SparkSession


class ValidationPersistenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("validation-persistence-tests")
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

    @patch("jobs.validations.engine.persistence.group_failures")
    def test_detailed_merge_replaces_ids_and_matches_null_keys(self, group):
        results = Mock()
        staged = group.return_value.localCheckpoint.return_value
        store_detailed_failures(results)
        statement = results.sparkSession.sql.call_args.args[0]
        self.assertIn("`exposed`.`riesgo_detallado`", statement)
        self.assertIn("target.`codigo_titular` <=> source.`codigo_titular`", statement)
        self.assertIn(
            "target.validaciones_incumplidas = source.validaciones_incumplidas",
            statement,
        )
        self.assertNotIn("array_union", statement)
        self.assertIn(
            "WHEN NOT MATCHED AND size(source.validaciones_incumplidas) > 0 THEN INSERT",
            statement,
        )
        staged.unpersist.assert_called_once()
        results.sparkSession.catalog.dropTempView.assert_called_once()

    def test_evaluated_keys_include_empty_ids_for_corrected_records(self):
        frame = self.spark.createDataFrame(
            [(202603, "H1", 5), (202603, "H2", -1)],
            "fproceso int, codigo_titular string, amount int",
        )
        with patch.object(self.spark, "table", return_value=frame):
            outcomes = _run_rules(
                self.spark,
                [("NEW", "T(orders).amount > 0")],
                include_passes=True,
            )
        self.assertEqual(
            {
                row.codigo_titular: row.validaciones_incumplidas
                for row in outcomes.collect()
            },
            {"H1": [], "H2": ["NEW"]},
        )
