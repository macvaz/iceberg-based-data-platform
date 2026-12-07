import importlib
import unittest
from dataclasses import replace
from unittest.mock import patch

api_module = importlib.import_module("api.api")
catalog_module = importlib.import_module("api.routes.catalog")
common_module = importlib.import_module("api.services.common")
generator_module = importlib.import_module("api.routes.generator")
tables_module = importlib.import_module("api.routes.tables")


class TableDefinitionApiTests(unittest.TestCase):
    def test_openapi_groups_endpoints_by_purpose(self):
        openapi = api_module.api.openapi()
        paths = openapi["paths"]

        self.assertEqual(paths["/health"]["get"]["tags"], ["Health"])
        self.assertEqual(
            [tag["name"] for tag in openapi["tags"]],
            ["Catalog", "Table management", "Queries", "Data generator", "Health"],
        )
        self.assertEqual(paths["/catalog"]["get"]["tags"], ["Catalog"])
        self.assertNotIn("get", paths["/tables"])
        self.assertEqual(
            paths["/tables"]["put"]["tags"],
            ["Table management"],
        )
        self.assertEqual(
            paths["/tables"]["delete"]["tags"],
            ["Table management"],
        )
        self.assertNotIn("/tables/detail", paths)
        self.assertEqual(
            paths["/tables/indexes"]["put"]["tags"],
            ["Table management"],
        )
        self.assertEqual(
            paths["/tables/data"]["post"]["tags"],
            ["Data generator"],
        )
        self.assertEqual(
            paths["/tables/query"]["get"]["tags"],
            ["Queries"],
        )
        self.assertEqual(
            paths["/catalog/definition"]["get"]["parameters"][0]["schema"]["default"],
            "aggregated_risk",
        )

        for path, method in (
            ("/tables", "put"),
            ("/tables", "delete"),
            ("/tables/data", "post"),
            ("/tables/indexes", "put"),
            ("/tables/query", "get"),
        ):
            parameters = paths[path][method]["parameters"]
            table_name = next(
                parameter for parameter in parameters if parameter["name"] == "table_name"
            )
            self.assertEqual(table_name["in"], "query")
            self.assertEqual(table_name["schema"]["default"], "aggregated_risk")

    def test_definition_response_exposes_domains_partitions_and_indexes(self):
        response = catalog_module.table_definition("aggregated_risk")

        self.assertEqual(response["format"], "iceberg")
        self.assertEqual(response["business_key"], ["holder_id", "month"])
        self.assertEqual(response["partition_columns"], ["month"])
        self.assertEqual(response["index_columns"], ["date_time", "holder_id"])
        self.assertEqual(response["record_size_bytes"], 121)
        holder_id = next(
            column for column in response["columns"] if column["name"] == "holder_id"
        )
        self.assertEqual(
            holder_id["domain_expr"], "ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN"
        )
        product_type = next(
            column for column in response["columns"] if column["name"] == "product_type"
        )
        self.assertIsInstance(product_type["domain"], str)
        self.assertTrue(product_type["domain"])
        self.assertNotIn("description", product_type["domain"])
        month = next(column for column in response["columns"] if column["name"] == "month")
        self.assertNotIn("domain", month)
        self.assertNotIn("length", month)

    def test_lance_definition_response_is_available_separately(self):
        response = catalog_module.table_definition("aggregated_risk_lance")

        self.assertEqual(response["name"], "aggregated_risk_lance")
        self.assertEqual(response["format"], "lance")

    def test_definition_response_exposes_iceberg_format(self):
        definition = replace(
            catalog_module.require_catalog_definition("aggregated_risk"),
            format="iceberg",
        )
        with patch.object(
            catalog_module, "require_catalog_definition", return_value=definition
        ):
            response = catalog_module.table_definition("aggregated_risk")

        self.assertEqual(response["format"], "iceberg")

    def test_registered_table_helper_only_includes_supported_definitions(self):
        with patch.object(common_module.lance_catalog, "list_tables") as list_tables:
            list_tables.return_value = [
                "aggregated_risk",
                "aggregated_risk_lance",
                "hits",
            ]

            self.assertEqual(
                common_module.list_table_names(common_module.CATALOG_NAMESPACE),
                ["aggregated_risk", "aggregated_risk_lance"],
            )

    @patch("api.routes.tables.register_lance_table")
    @patch("api.routes.tables.LanceCatalog")
    def test_register_endpoint_uses_a_table_definition(
        self, catalog_type, register_lance
    ):
        catalog_type.return_value.get_location.return_value = "s3://bucket/table"

        response = tables_module.create_table("aggregated_risk_lance", "curated")

        register_lance.assert_called_once_with(
            namespace="curated",
            dataset="aggregated_risk_lance",
        )
        self.assertEqual(response["location"], "s3://bucket/table")

    @patch("api.routes.generator.generate_and_write")
    def test_generate_endpoint_forwards_request_options(self, generate):
        generate.return_value.uri = "s3://bucket/table/month=202603.lance"
        with patch("api.routes.generator.IcebergCatalog") as iceberg_catalog:
            iceberg_catalog.return_value.get_location.return_value = (
                "s3://bucket/iceberg/aggregated_risk"
            )

            with patch(
                "api.services.common.list_table_names", return_value=["aggregated_risk"]
            ):
                response = generator_module.generate_table_data(
                    generator_module.GenerateDataRequest(
                        month=202603,
                        rows=1_000_000,
                        seed=9,
                        mode="append",
                    ),
                    "aggregated_risk",
                    "curated",
                )

        generate.assert_called_once_with(
            table_name="aggregated_risk",
            row_count=1_000_000,
            namespace="curated",
            mode="append",
            seed=9,
            month=202603,
        )
        self.assertEqual(response["rows_written"], 1_000_000)
        self.assertEqual(response["location"], "s3://bucket/iceberg/aggregated_risk")

    @patch("api.routes.tables.create_index")
    def test_index_update_uses_only_definition_index_columns(self, index_creator):
        dataset = index_creator.return_value
        dataset.uri = "s3://bucket/table/month=202603.lance"

        with patch(
            "api.services.common.list_table_names",
            return_value=["aggregated_risk_lance"],
        ):
            response = tables_module.update_table_indexes(
                "aggregated_risk_lance",
                partition_value="202603",
                namespace="curated",
            )

        index_creator.assert_called_once_with(
            dataset_name="aggregated_risk_lance",
            namespace="curated",
            partition_value="202603",
        )
        self.assertEqual(response["partition_value"], "202603")
        self.assertEqual(response["indexes"], ["date_time", "holder_id"])

    @patch("api.routes.tables.delete_lance_table")
    def test_delete_endpoint_deletes_the_named_catalog_table(self, delete_table):
        response = tables_module.delete_table("aggregated_risk_lance", "curated")

        delete_table.assert_called_once_with(
            table="aggregated_risk_lance",
            namespace="curated",
        )
        self.assertEqual(response["status"], "deleted")


if __name__ == "__main__":
    unittest.main()
