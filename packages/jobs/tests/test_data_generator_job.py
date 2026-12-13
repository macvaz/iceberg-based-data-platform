import unittest
from unittest.mock import Mock, patch

from datamodel.aggregated_risk.constants import (
    DEFAULT_HOLDER_ID,
    DEFAULT_MONTH,
    HOLDER_ID,
    MONTH,
)
from datamodel.aggregated_risk.table import AGGREGATED_RISK_TABLE
from jobs.data_generator import generate_and_merge, generate_and_write


class DataGeneratorJobTests(unittest.TestCase):
    def test_partitioned_table_requires_month(self):
        with self.assertRaisesRegex(ValueError, "month value is required"):
            generate_and_write("aggregated_risk", row_count=10)

    def test_partitioned_table_validates_month_format(self):
        with self.assertRaisesRegex(ValueError, "YYYYMM"):
            generate_and_write("aggregated_risk", row_count=10, month=202613)

    @patch("jobs.data_generator.job.generate_dataframe")
    @patch("jobs.data_generator.job.SparkConnectCatalog")
    @patch("jobs.data_generator.job.SparkSession")
    def test_generates_and_writes_partitioned_data(
        self, spark_session, catalog_type, generate_dataframe
    ):
        catalog = catalog_type.return_value
        catalog.connect_url = "sc://spark:15002"
        session = spark_session.builder.remote.return_value.getOrCreate.return_value
        dataframe = Mock()
        generate_dataframe.return_value = dataframe
        catalog.write.return_value = "written"

        result = generate_and_write(
            "aggregated_risk",
            row_count=20,
            namespace="curated",
            mode="overwrite",
            seed=7,
            month=202603,
        )

        self.assertEqual(result, "written")
        generate_dataframe.assert_called_once()
        self.assertEqual(generate_dataframe.call_args.args[:2], (session, unittest.mock.ANY))
        self.assertEqual(
            generate_dataframe.call_args.kwargs["field_values"],
            {"month": (202603,), HOLDER_ID: (DEFAULT_HOLDER_ID,)},
        )
        self.assertEqual(generate_dataframe.call_args.kwargs["seed"], 7)
        catalog.write.assert_called_once_with(
            "aggregated_risk", "curated", dataframe, mode="overwrite"
        )

    @patch("jobs.data_generator.job.merge_dataframe")
    @patch("jobs.data_generator.job.generate_dataframe")
    @patch("jobs.data_generator.job.SparkConnectCatalog")
    @patch("jobs.data_generator.job.SparkSession")
    def test_generates_1000_rows_with_default_holder_and_merges(
        self, spark_session, catalog_type, generate_dataframe, merge_dataframe
    ):
        catalog = catalog_type.return_value
        catalog.connect_url = "sc://spark:15002"
        session = spark_session.builder.remote.return_value.getOrCreate.return_value
        dataframe = Mock()
        generate_dataframe.return_value = dataframe
        with patch(
            "jobs.data_generator.job.get_table_definition",
            return_value=AGGREGATED_RISK_TABLE,
        ):
            result = generate_and_merge("aggregated_risk", seed=11)

        self.assertEqual(result, merge_dataframe.return_value)
        self.assertEqual(
            AGGREGATED_RISK_TABLE.business_key,
            (HOLDER_ID, MONTH),
        )
        generate_dataframe.assert_called_once_with(
            session,
            AGGREGATED_RISK_TABLE,
            row_count=1000,
            field_values={MONTH: (DEFAULT_MONTH,), HOLDER_ID: (DEFAULT_HOLDER_ID,)},
            seed=11,
        )
        merge_dataframe.assert_called_once_with(
            dataframe, AGGREGATED_RISK_TABLE, "curated"
        )


if __name__ == "__main__":
    unittest.main()
