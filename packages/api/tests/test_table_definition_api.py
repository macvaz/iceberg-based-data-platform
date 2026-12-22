import importlib
import unittest
from unittest.mock import patch

from fastapi import HTTPException

api_module = importlib.import_module("api.api")
catalog_module = importlib.import_module("api.routes.catalog")


class CatalogApiTests(unittest.TestCase):
    def test_openapi_exposes_only_catalog_query_and_health_routes(self):
        openapi = api_module.api.openapi()
        paths = openapi["paths"]

        self.assertEqual(
            [tag["name"] for tag in openapi["tags"]],
            ["Catalog", "Queries", "Health"],
        )
        self.assertEqual(paths["/health"]["get"]["tags"], ["Health"])
        self.assertEqual(paths["/catalog"]["get"]["tags"], ["Catalog"])
        self.assertEqual(paths["/catalog/definition"]["get"]["tags"], ["Catalog"])
        self.assertEqual(paths["/tables/query"]["get"]["tags"], ["Queries"])
        self.assertEqual(
            paths["/catalog/definition"]["get"]["parameters"][0]["schema"]["default"],
            "riesgo_agregado",
        )
        query_parameters = {
            parameter["name"]
            for parameter in paths["/tables/query"]["get"]["parameters"]
        }
        self.assertIn("filter_columns", query_parameters)
        self.assertIn("values", query_parameters)
        query_defaults = {
            parameter["name"]: parameter["schema"].get("default")
            for parameter in paths["/tables/query"]["get"]["parameters"]
        }
        self.assertEqual(query_defaults["filter_columns"], "fproceso,codigo_titular")
        self.assertEqual(query_defaults["values"], "202609,ESO12600332")
        self.assertNotIn("/tables", paths)
        self.assertNotIn("/tables/data", paths)

    def test_catalog_lists_qualified_tables_across_iceberg_namespaces(self):
        with patch.object(
            catalog_module.duckdb_query,
            "list_tables",
            return_value=["exposed.existing_table", "raw.source_table"],
        ) as list_tables:
            response = catalog_module.table_definitions()

        list_tables.assert_called_once_with()
        self.assertEqual(
            response,
            {"table_definitions": ["exposed.existing_table", "raw.source_table"]},
        )

    def test_definition_response_exposes_domains_and_partitions(self):
        response = catalog_module.table_definition("riesgo_agregado")

        self.assertEqual(response["format"], "iceberg")
        self.assertEqual(response["business_key"], ["codigo_titular", "fproceso"])
        self.assertEqual(response["partition_columns"], ["fproceso"])
        self.assertEqual(response["record_size_bytes"], 121)
        codigo_titular = next(
            column
            for column in response["columns"]
            if column["name"] == "codigo_titular"
        )
        self.assertEqual(
            codigo_titular["domain_expr"],
            "ESNNNNNNNNL || ESLNNNNNNNN || USNNNNNNNNN",
        )
        product_type = next(
            column
            for column in response["columns"]
            if column["name"] == "tipo_producto"
        )
        self.assertIsInstance(product_type["domain"], str)
        self.assertTrue(product_type["domain"])
        self.assertNotIn("label", product_type)
        self.assertNotIn("description", product_type["domain"])
        fproceso = next(
            column for column in response["columns"] if column["name"] == "fproceso"
        )
        self.assertNotIn("domain", fproceso)
        self.assertNotIn("length", fproceso)

    def test_resultado_validaciones_definition_exposes_array_column(self):
        response = catalog_module.table_definition("resultado_validaciones")

        self.assertEqual(
            [column["name"] for column in response["columns"]],
            [
                "fproceso",
                "entidad",
                "codigo_operacion",
                "codigo_titular",
                "validaciones_incumplidas",
            ],
        )
        validaciones_incumplidas = response["columns"][4]
        self.assertEqual(validaciones_incumplidas["type"], "array<string>")
        self.assertIsNone(response["record_size_bytes"])

    def test_unknown_definition_is_not_available(self):
        with self.assertRaises(HTTPException) as raised:
            catalog_module.table_definition("unsupported_table")

        self.assertEqual(raised.exception.status_code, 404)

    def test_catalog_definition_preserves_iceberg_format(self):
        definition = catalog_module.require_catalog_definition("riesgo_agregado")
        with patch.object(
            catalog_module, "require_catalog_definition", return_value=definition
        ):
            response = catalog_module.table_definition("riesgo_agregado")

        self.assertEqual(response["format"], "iceberg")


if __name__ == "__main__":
    unittest.main()
