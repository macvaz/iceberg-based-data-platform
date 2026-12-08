import importlib
import unittest
from dataclasses import replace
from unittest.mock import patch

from fastapi import HTTPException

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
                parameter
                for parameter in parameters
                if parameter["name"] == "table_name"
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
        month = next(
            column for column in response["columns"] if column["name"] == "month"
        )
        self.assertNotIn("domain", month)
        self.assertNotIn("length", month)

    def test_unknown_definition_is_not_available(self):
        with self.assertRaises(HTTPException) as raised:
            catalog_module.table_definition("unsupported_table")

        self.assertEqual(raised.exception.status_code, 404)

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
        with (
            patch.object(
                common_module.iceberg_catalog,
                "list_tables",
                return_value=["aggregated_risk", "hits"],
            ),
        ):
            self.assertEqual(
                common_module.list_table_names(common_module.CATALOG_NAMESPACE),
                ["aggregated_risk"],
            )

    @patch("api.routes.tables.SparkConnectCatalog")
    def test_create_endpoint_uses_spark_connect_and_a_table_definition(
        self, creator_type
    ):
        creator_type.return_value.create_table.return_value = "s3://bucket/table"

        response = tables_module.create_table("aggregated_risk", "curated")

        creator_type.assert_called_once_with()
        creator_type.return_value.create_table.assert_called_once_with(
            common_module.require_table_definition("aggregated_risk"), "curated"
        )
        self.assertEqual(response["location"], "s3://bucket/table")

    @patch("api.routes.generator.generate_and_write")
    def test_generate_endpoint_forwards_request_options(self, generate):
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

    def test_index_update_is_not_supported(self):
        with (
            patch(
                "api.services.common.list_table_names",
                return_value=["aggregated_risk"],
            ),
            self.assertRaises(HTTPException) as raised,
        ):
            tables_module.update_table_indexes(
                "aggregated_risk",
                partition_value="202603",
                namespace="curated",
            )

        self.assertEqual(raised.exception.status_code, 422)
        self.assertIn("do not support indexes", raised.exception.detail)

    @patch("api.routes.tables.SparkConnectCatalog")
    def test_delete_endpoint_deletes_the_named_catalog_table(self, catalog_type):
        response = tables_module.delete_table("aggregated_risk", "curated")

        catalog_type.assert_called_once_with()
        catalog_type.return_value.drop_table.assert_called_once_with(
            "aggregated_risk", "curated"
        )
        self.assertEqual(response["status"], "deleted")

    @patch("api.routes.tables.SparkConnectCatalog")
    def test_delete_endpoint_returns_not_found_for_missing_table(self, catalog_type):
        from api.services.spark_connect import SparkConnectTableNotFoundError

        catalog_type.return_value.drop_table.side_effect = (
            SparkConnectTableNotFoundError(
                "Catalog table not found: curated.aggregated_risk"
            )
        )

        with self.assertRaises(HTTPException) as raised:
            tables_module.delete_table("aggregated_risk", "curated")

        self.assertEqual(raised.exception.status_code, 404)


if __name__ == "__main__":
    unittest.main()
