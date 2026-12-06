import importlib
import unittest
from unittest.mock import call, patch

api_module = importlib.import_module("api.api")


class TableDefinitionApiTests(unittest.TestCase):
    def test_openapi_groups_endpoints_by_purpose(self):
        paths = api_module.api.openapi()["paths"]

        self.assertEqual(paths["/health"]["get"]["tags"], ["Health"])
        self.assertEqual(
            paths["/table-definitions"]["get"]["tags"], ["Catalog"]
        )
        self.assertEqual(paths["/tables"]["get"]["tags"], ["Catalog"])
        self.assertEqual(
            paths["/tables/{table_name}/query"]["get"]["tags"],
            ["Table operations"],
        )

    def test_definition_response_exposes_domains_partitions_and_indexes(self):
        response = api_module.table_definition("aggregated_risk")

        self.assertEqual(response["partition_columns"], ["month"])
        self.assertEqual(response["index_columns"], ["date_time", "holder_id"])
        product_type = next(
            column for column in response["columns"] if column["name"] == "product_type"
        )
        self.assertTrue(product_type["domain"])

    def test_table_listing_only_includes_supported_definitions(self):
        with patch.object(api_module.lance_catalog, "list_tables") as list_tables:
            list_tables.return_value = ["aggregated_risk", "hits"]

            self.assertEqual(api_module.list_table_names(), ["aggregated_risk"])

    @patch("api.api.register_lance_table")
    @patch("api.api.LanceCatalog")
    def test_register_endpoint_uses_a_table_definition(
        self, catalog_type, register_lance
    ):
        catalog_type.return_value.get_location.return_value = "s3://bucket/table"

        response = api_module.create_table("aggregated_risk", "curated")

        register_lance.assert_called_once_with(
            namespace="curated",
            dataset="aggregated_risk",
        )
        self.assertEqual(response["location"], "s3://bucket/table")

    @patch("api.api.generate_and_write")
    def test_generate_endpoint_forwards_request_options(self, generate):
        generate.return_value.uri = "s3://bucket/table/month=202603.lance"

        with patch(
            "api.api.list_table_names", return_value=["aggregated_risk"]
        ):
            response = api_module.generate_table_data(
                "aggregated_risk",
                api_module.GenerateDataRequest(
                    month=202603,
                    rows=50,
                    seed=9,
                    mode="append",
                ),
                "curated",
            )

        generate.assert_called_once_with(
            table_name="aggregated_risk",
            row_count=50,
            namespace="curated",
            mode="append",
            seed=9,
            month=202603,
        )
        self.assertEqual(response["rows_written"], 50)

    @patch("api.api.LanceCatalog")
    def test_index_update_uses_only_definition_index_columns(self, catalog_type):
        dataset = catalog_type.return_value.open_partition.return_value
        dataset.uri = "s3://bucket/table/month=202603.lance"

        with patch(
            "api.api.list_table_names", return_value=["aggregated_risk"]
        ):
            response = api_module.update_table_indexes(
                "aggregated_risk",
                month=202603,
                namespace="curated",
            )

        self.assertEqual(
            dataset.create_scalar_index.call_args_list,
            [
                call("date_time", "BTREE", replace=True),
                call("holder_id", "BTREE", replace=True),
            ],
        )
        self.assertEqual(response["indexes"], ["date_time", "holder_id"])

    @patch("api.api.delete_lance_table")
    def test_delete_endpoint_deletes_the_named_catalog_table(self, delete_table):
        response = api_module.delete_table("aggregated_risk", "curated")

        delete_table.assert_called_once_with(
            table="aggregated_risk",
            namespace="curated",
        )
        self.assertEqual(response["status"], "deleted")


if __name__ == "__main__":
    unittest.main()
