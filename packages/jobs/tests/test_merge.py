import unittest
from unittest.mock import Mock, patch

from commons.datamodel.definitions import ColumnDefinition, TableDefinition
from commons.datamodel.types import int32, string
from datamodel.defaults import (
    FPROCESO,
    IDENTIFICADOR_TITULAR,
    TIPO_PRODUCTO,
)
from jobs.etls.commons.merge import build_merge_sql, merge_dataframe


class MergeTests(unittest.TestCase):
    def setUp(self):
        self.definition = TableDefinition(
            name="example_risk",
            columns=(
                ColumnDefinition(IDENTIFICADOR_TITULAR, string()),
                ColumnDefinition(TIPO_PRODUCTO, string()),
                ColumnDefinition(FPROCESO, int32()),
            ),
            business_key=(IDENTIFICADOR_TITULAR, FPROCESO),
        )

    def test_build_merge_sql_uses_key_and_definition_columns(self):
        statement = build_merge_sql(self.definition, "incoming", "modeled")

        self.assertIn(
            "MERGE INTO `iceberg_catalog`.`modeled`.`example_risk`", statement
        )
        self.assertIn(
            f"ON `target`.`{IDENTIFICADOR_TITULAR}` = `source`.`{IDENTIFICADOR_TITULAR}` "
            f"AND `target`.`{FPROCESO}` = `source`.`{FPROCESO}`",
            statement,
        )
        self.assertIn(
            f"WHEN MATCHED THEN UPDATE SET `target`.`{TIPO_PRODUCTO}` = "
            f"`source`.`{TIPO_PRODUCTO}`",
            statement,
        )
        self.assertIn(
            f"INSERT (`{IDENTIFICADOR_TITULAR}`, `{TIPO_PRODUCTO}`, `{FPROCESO}`) "
            f"VALUES (`source`.`{IDENTIFICADOR_TITULAR}`, `source`.`{TIPO_PRODUCTO}`, "
            f"`source`.`{FPROCESO}`)",
            statement,
        )

    def test_build_merge_sql_requires_business_key(self):
        definition = TableDefinition(
            name="events",
            columns=(ColumnDefinition(IDENTIFICADOR_TITULAR, string()),),
        )

        with self.assertRaisesRegex(ValueError, "business key"):
            build_merge_sql(definition, "incoming")

    def test_merge_registers_source_runs_sql_and_drops_temp_view(self):
        dataframe = Mock()
        dataframe.columns = [IDENTIFICADOR_TITULAR, TIPO_PRODUCTO, FPROCESO]
        dataframe.localCheckpoint.return_value = dataframe

        matching_rows = Mock()
        matching_rows.collect.return_value = [Mock()]
        previous_snapshot = Mock()
        previous_snapshot.collect.return_value = [
            Mock(
                **{
                    "asDict.return_value": {
                        "snapshot_id": 10,
                        "added_delete_files": 0,
                    }
                }
            )
        ]
        delete_snapshot = Mock()
        delete_snapshot.collect.return_value = [
            Mock(
                **{
                    "asDict.return_value": {
                        "snapshot_id": 11,
                        "added_delete_files": "1",
                    }
                }
            )
        ]
        delete_result = Mock()
        insert_result = Mock()
        dataframe.sparkSession.sql.side_effect = [
            Mock(),
            matching_rows,
            previous_snapshot,
            delete_result,
            delete_snapshot,
            insert_result,
        ]

        result = merge_dataframe(dataframe, self.definition)

        dataframe.createOrReplaceTempView.assert_called_once()
        mode_statement, matching_statement, _, delete_statement, _, insert_statement = (
            call.args[0] for call in dataframe.sparkSession.sql.call_args_list
        )
        self.assertIn("write.merge.mode' = 'merge-on-read'", mode_statement)
        self.assertIn("write.delete.mode' = 'merge-on-read'", mode_statement)
        self.assertIn(
            f"INNER JOIN (SELECT DISTINCT `{IDENTIFICADOR_TITULAR}`, `{FPROCESO}`",
            matching_statement,
        )
        self.assertIn(
            "MERGE INTO `iceberg_catalog`.`modeled`.`example_risk`",
            delete_statement,
        )
        self.assertIn(
            f"USING (SELECT DISTINCT `{IDENTIFICADOR_TITULAR}`, `{FPROCESO}` FROM",
            delete_statement,
        )
        self.assertIn("WHEN MATCHED THEN DELETE", delete_statement)
        self.assertIn(
            "INSERT INTO `iceberg_catalog`.`modeled`.`example_risk`",
            insert_statement,
        )
        self.assertIn(
            f"SELECT `{IDENTIFICADOR_TITULAR}`, `{TIPO_PRODUCTO}`, `{FPROCESO}` FROM",
            insert_statement,
        )
        dataframe.sparkSession.catalog.dropTempView.assert_called_once_with(
            dataframe.createOrReplaceTempView.call_args.args[0]
        )
        self.assertEqual(result, insert_result)
        delete_result.collect.assert_called_once_with()
        insert_result.collect.assert_called_once_with()
        dataframe.localCheckpoint.assert_called_once_with(eager=True)
        dataframe.unpersist.assert_called_once_with()

    def test_merge_without_matching_target_rows_inserts_source_without_delete_file(
        self,
    ):
        dataframe = Mock()
        dataframe.columns = [IDENTIFICADOR_TITULAR, TIPO_PRODUCTO, FPROCESO]
        dataframe.localCheckpoint.return_value = dataframe
        no_matching_rows = Mock()
        no_matching_rows.collect.return_value = []
        delete_result = Mock()
        insert_result = Mock()
        dataframe.sparkSession.sql.side_effect = [
            Mock(),
            no_matching_rows,
            delete_result,
            insert_result,
        ]

        result = merge_dataframe(dataframe, self.definition)

        self.assertEqual(result, insert_result)
        delete_result.collect.assert_called_once_with()
        insert_result.collect.assert_called_once_with()
        self.assertEqual(dataframe.sparkSession.sql.call_count, 4)
        insert_statement = dataframe.sparkSession.sql.call_args_list[-1].args[0]
        self.assertIn(
            f"SELECT `{IDENTIFICADOR_TITULAR}`, `{TIPO_PRODUCTO}`, `{FPROCESO}` FROM",
            insert_statement,
        )

    def test_merge_raises_after_insert_if_matched_rows_have_no_delete_file(self):
        dataframe = Mock()
        dataframe.columns = [IDENTIFICADOR_TITULAR, TIPO_PRODUCTO, FPROCESO]
        dataframe.localCheckpoint.return_value = dataframe
        matching_rows = Mock()
        matching_rows.collect.return_value = [Mock()]
        snapshot = Mock()
        snapshot.collect.return_value = [
            Mock(
                **{
                    "asDict.return_value": {
                        "snapshot_id": 10,
                        "added_delete_files": 0,
                    }
                }
            )
        ]
        delete_result = Mock()
        insert_result = Mock()
        dataframe.sparkSession.sql.side_effect = [
            Mock(),
            matching_rows,
            snapshot,
            delete_result,
            snapshot,
            insert_result,
        ]

        with self.assertRaisesRegex(
            RuntimeError, "did not commit an Iceberg delete file"
        ):
            merge_dataframe(dataframe, self.definition)

        self.assertEqual(dataframe.sparkSession.sql.call_count, 6)

    def test_merge_rejects_missing_dataframe_columns(self):
        dataframe = Mock()
        dataframe.columns = [IDENTIFICADOR_TITULAR]

        with self.assertRaisesRegex(ValueError, "missing table columns"):
            merge_dataframe(dataframe, self.definition)

        dataframe.createOrReplaceTempView.assert_not_called()

    @patch(
        "jobs.etls.commons.merge._latest_snapshot", side_effect=[(10, 0), (11, 1)]
    )
    def test_replacement_keys_can_delete_groups_without_output_rows(self, snapshots):
        dataframe = Mock()
        dataframe.columns = [IDENTIFICADOR_TITULAR, TIPO_PRODUCTO, FPROCESO]
        dataframe.localCheckpoint.return_value = dataframe
        keys = Mock()
        keys.columns = [FPROCESO]
        staged_keys = keys.unionByName.return_value.distinct.return_value
        staged_keys.localCheckpoint.return_value = staged_keys
        matching_rows = Mock()
        matching_rows.collect.return_value = [Mock()]
        insert_result = Mock()
        dataframe.sparkSession.sql.side_effect = [
            Mock(),
            matching_rows,
            Mock(),
            insert_result,
        ]

        result = merge_dataframe(
            dataframe, self.definition, "exposed", replace_keys=keys
        )

        source_view = dataframe.createOrReplaceTempView.call_args.args[0]
        keys_view = staged_keys.createOrReplaceTempView.call_args.args[0]
        self.assertNotEqual(source_view, keys_view)
        dataframe.select.assert_called_once_with(FPROCESO)
        keys.unionByName.assert_called_once_with(dataframe.select.return_value)
        staged_keys.localCheckpoint.assert_called_once_with(eager=True)
        _, matching_statement, delete_statement, insert_statement = (
            call.args[0] for call in dataframe.sparkSession.sql.call_args_list
        )
        for statement in (matching_statement, delete_statement):
            self.assertIn(f"SELECT DISTINCT `{FPROCESO}` FROM `{keys_view}`", statement)
            self.assertIn(f"`target`.`{FPROCESO}` <=> `source`.`{FPROCESO}`", statement)
            self.assertNotIn(f"`target`.`{IDENTIFICADOR_TITULAR}`", statement)
        self.assertIn("WHEN MATCHED THEN DELETE", delete_statement)
        self.assertIn(f"FROM `{source_view}`", insert_statement)
        self.assertNotIn(keys_view, insert_statement)
        self.assertIs(result, insert_result)
        self.assertEqual(snapshots.call_count, 2)
        dataframe.unpersist.assert_called_once_with()
        staged_keys.unpersist.assert_called_once_with()
        self.assertEqual(dataframe.sparkSession.catalog.dropTempView.call_count, 2)

    def test_replacement_keys_must_be_a_nonempty_subset_of_business_key(self):
        dataframe = Mock()
        dataframe.columns = [IDENTIFICADOR_TITULAR, TIPO_PRODUCTO, FPROCESO]
        for columns in ([], [TIPO_PRODUCTO], ["unknown"]):
            with self.subTest(columns=columns):
                keys = Mock()
                keys.columns = columns
                with self.assertRaisesRegex(ValueError, "subset of the business key"):
                    merge_dataframe(dataframe, self.definition, replace_keys=keys)
        dataframe.localCheckpoint.assert_not_called()

    def test_replacement_key_checkpoint_failure_cleans_up_source(self):
        dataframe = Mock()
        dataframe.columns = [IDENTIFICADOR_TITULAR, TIPO_PRODUCTO, FPROCESO]
        dataframe.localCheckpoint.return_value = dataframe
        keys = Mock()
        keys.columns = [FPROCESO]
        staged_keys = keys.unionByName.return_value.distinct.return_value
        staged_keys.localCheckpoint.side_effect = RuntimeError("checkpoint failed")

        with self.assertRaisesRegex(RuntimeError, "checkpoint failed"):
            merge_dataframe(dataframe, self.definition, replace_keys=keys)

        dataframe.sparkSession.sql.assert_not_called()
        dataframe.sparkSession.catalog.dropTempView.assert_called_once_with(
            dataframe.createOrReplaceTempView.call_args.args[0]
        )
        dataframe.unpersist.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
