import unittest
from unittest.mock import Mock, patch

from datamodel.defaults import (
    DEFAULT_FPROCESO,
    DEFAULT_HOLDER_ID,
    FPROCESO,
    IDENTIFICADOR_TITULAR,
)
from datamodel.tables.registry import get_table_definition
from jobs.data_generator import generate_and_merge, generate_and_write


class DataGeneratorJobTests(unittest.TestCase):
    def test_partitioned_table_requires_fproceso(self):
        with self.assertRaisesRegex(ValueError, "fproceso value is required"):
            generate_and_write("operaciones_titular", row_count=10)

    def test_partitioned_table_validates_fproceso_format(self):
        with self.assertRaisesRegex(ValueError, "YYYYMM"):
            generate_and_write("operaciones_titular", row_count=10, fproceso=202613)

    @patch("jobs.data_generator.job.generate_dataframe")
    @patch("jobs.data_generator.job.SparkCatalog")
    def test_generates_and_writes_partitioned_data(
        self, catalog_type, generate_dataframe
    ):
        catalog = catalog_type.return_value
        session = Mock()
        dataframe = Mock()
        generate_dataframe.return_value = dataframe
        catalog.write.return_value = "written"

        result = generate_and_write(
            "operaciones_titular",
            row_count=20,
            namespace="modeled",
            mode="overwrite",
            seed=7,
            fproceso=202603,
            spark=session,
        )

        self.assertEqual(result, "written")
        catalog_type.assert_called_once_with(session)
        generate_dataframe.assert_called_once()
        self.assertEqual(
            generate_dataframe.call_args.args[:2], (session, unittest.mock.ANY)
        )
        self.assertEqual(
            generate_dataframe.call_args.kwargs["field_values"],
            {"fproceso": (202603,), IDENTIFICADOR_TITULAR: (DEFAULT_HOLDER_ID,)},
        )
        self.assertEqual(generate_dataframe.call_args.kwargs["seed"], 7)
        catalog.write.assert_called_once_with(
            "operaciones_titular", "modeled", dataframe, mode="overwrite"
        )

    @patch("jobs.data_generator.job.merge_dataframe")
    @patch("jobs.data_generator.job.generate_dataframe")
    @patch("jobs.data_generator.job.SparkCatalog")
    def test_generates_1000_rows_with_default_holder_and_merges(
        self, catalog_type, generate_dataframe, merge_dataframe
    ):
        definition = get_table_definition("operaciones_titular")
        session = Mock()
        dataframe = Mock()
        generate_dataframe.return_value = dataframe
        with patch(
            "jobs.data_generator.job.get_table_definition",
            return_value=definition,
        ):
            result = generate_and_merge("operaciones_titular", seed=11, spark=session)

        self.assertEqual(result, merge_dataframe.return_value)
        catalog_type.assert_called_once_with(session)
        self.assertEqual(
            definition.business_key,
            (IDENTIFICADOR_TITULAR, FPROCESO, "codigo_operacion", "entidad"),
        )
        generate_dataframe.assert_called_once_with(
            session,
            definition,
            row_count=1000,
            field_values={
                FPROCESO: (DEFAULT_FPROCESO,),
                IDENTIFICADOR_TITULAR: (DEFAULT_HOLDER_ID,),
            },
            seed=11,
        )
        merge_dataframe.assert_called_once_with(dataframe, definition, "modeled")


if __name__ == "__main__":
    unittest.main()
