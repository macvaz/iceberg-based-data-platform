import importlib
import unittest
from unittest.mock import patch

from datamodel.defaults import (
    DEFAULT_FILTER_COLUMNS,
    DEFAULT_FILTER_VALUES,
    DEFAULT_FPROCESO,
    DEFAULT_HOLDER_ID,
)
from fastapi import HTTPException

api_module = importlib.import_module("api.api")
catalog_module = importlib.import_module("api.routes.catalog")
iceberg_catalog_module = importlib.import_module("api.services.iceberg_catalog")


class CatalogApiTests(unittest.TestCase):
    def test_openapi_exposes_catalog_query_report_and_health_routes(self):
        openapi = api_module.api.openapi()
        paths = openapi["paths"]

        self.assertEqual(
            [tag["name"] for tag in openapi["tags"]],
            ["Catalog", "Queries", "Reports", "Health"],
        )
        self.assertEqual(paths["/health"]["get"]["tags"], ["Health"])
        self.assertEqual(paths["/catalog"]["get"]["tags"], ["Catalog"])
        self.assertEqual(paths["/catalog/definition"]["get"]["tags"], ["Catalog"])
        self.assertEqual(paths["/tables/query"]["get"]["tags"], ["Queries"])
        self.assertEqual(paths["/reports"]["get"]["tags"], ["Reports"])
        report_parameters = {
            parameter["name"]: parameter
            for parameter in paths["/reports"]["get"]["parameters"]
        }
        self.assertEqual(
            set(report_parameters), {"titular", "fproceso", "type"}
        )
        self.assertEqual(
            report_parameters["titular"]["schema"]["default"], DEFAULT_HOLDER_ID
        )
        self.assertEqual(
            report_parameters["fproceso"]["schema"]["default"], DEFAULT_FPROCESO
        )
        self.assertEqual(
            report_parameters["type"]["schema"]["enum"], ["detailed", "aggregated"]
        )
        self.assertEqual(
            paths["/catalog/definition"]["get"]["parameters"][0]["schema"]["default"],
            "operaciones_titular",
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
        self.assertEqual(query_defaults["table_name"], "operaciones_titular")
        self.assertEqual(query_defaults["filter_columns"], DEFAULT_FILTER_COLUMNS)
        self.assertEqual(query_defaults["values"], DEFAULT_FILTER_VALUES)
        self.assertNotIn("namespace", query_parameters)
        self.assertNotIn("/tables", paths)
        self.assertNotIn("/tables/data", paths)

    def test_catalog_lists_qualified_tables_across_iceberg_namespaces(self):
        with patch.object(
            catalog_module.iceberg_rest_catalog,
            "list_tables",
            return_value=["exposed.existing_table"],
        ) as list_tables:
            response = catalog_module.table_definitions()

        list_tables.assert_called_once_with(namespace="exposed")
        self.assertEqual(response, {"tables": ["exposed.existing_table"]})

    def test_rest_catalog_lists_only_the_requested_namespace(self):
        catalog = iceberg_catalog_module.IcebergRestCatalog(uri="http://catalog.test")
        responses = [
            {
                "identifiers": [
                    {"namespace": ["exposed"], "name": "current"},
                    {"namespace": ["exposed"], "name": "legacy"},
                ]
            }
        ]
        requested: list[tuple[str, dict[str, str] | None]] = []

        def get_json(path, params=None):
            requested.append((path, params))
            return responses.pop(0)

        with patch.object(catalog, "_get_json", side_effect=get_json):
            tables = catalog.list_tables(namespace="exposed")

        self.assertEqual(tables, ["exposed.current", "exposed.legacy"])
        self.assertEqual(requested, [("namespaces/exposed/tables", None)])

    def test_rest_catalog_lists_tables_across_namespaces_and_pages(self):
        catalog = iceberg_catalog_module.IcebergRestCatalog(uri="http://catalog.test")
        responses = [
            {"namespaces": [["exposed"]], "next-page-token": "namespace-page-2"},
            {"namespaces": [["raw"]]},
            {
                "identifiers": [{"namespace": ["exposed"], "name": "current"}],
                "next-page-token": "table-page-2",
            },
            {"identifiers": [{"namespace": ["exposed"], "name": "legacy"}]},
            {"identifiers": [{"namespace": ["raw"], "name": "source"}]},
        ]
        requested: list[tuple[str, dict[str, str] | None]] = []

        def get_json(path, params=None):
            requested.append((path, params))
            return responses.pop(0)

        with patch.object(catalog, "_get_json", side_effect=get_json):
            tables = catalog.list_tables()

        self.assertEqual(
            tables,
            ["exposed.current", "exposed.legacy", "raw.source"],
        )
        self.assertEqual(
            requested,
            [
                ("namespaces", None),
                ("namespaces", {"pageToken": "namespace-page-2"}),
                ("namespaces/exposed/tables", None),
                (
                    "namespaces/exposed/tables",
                    {"pageToken": "table-page-2"},
                ),
                ("namespaces/raw/tables", None),
            ],
        )

    def test_definition_response_exposes_domains_and_partitions(self):
        with patch.object(
            catalog_module.iceberg_rest_catalog,
            "list_tables",
            return_value=["exposed.operaciones_titular"],
        ):
            response = catalog_module.table_definition("operaciones_titular")

        self.assertEqual(response["format"], "iceberg")
        self.assertEqual(
            response["business_key"],
            ["codigo_titular", "fproceso", "codigo_operacion", "entidad"],
        )
        self.assertEqual(response["partition_columns"], ["fproceso"])
        self.assertIsNone(response["record_size_bytes"])
        codigo_titular = next(
            column
            for column in response["columns"]
            if column["name"] == "codigo_titular"
        )
        self.assertEqual(
            codigo_titular["domain_expr"],
            "ESNNNNNNNNV",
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

    def test_unknown_definition_is_not_available(self):
        with (
            patch.object(
                catalog_module.iceberg_rest_catalog,
                "list_tables",
                return_value=["exposed.unsupported_table"],
            ),
            self.assertRaises(HTTPException) as raised,
        ):
            catalog_module.table_definition("unsupported_table")

        self.assertEqual(raised.exception.status_code, 404)

    def test_definition_from_non_exposed_namespace_is_not_available(self):
        with (
            patch.object(
                catalog_module.iceberg_rest_catalog,
                "list_tables",
                return_value=["exposed.operaciones_titular"],
            ),
            patch.object(catalog_module, "get_table_definition") as get_definition,
            self.assertRaises(HTTPException) as raised,
        ):
            catalog_module.table_definition("raw.operaciones_titular")

        self.assertEqual(raised.exception.status_code, 404)
        get_definition.assert_not_called()

    def test_catalog_definition_preserves_iceberg_format(self):
        with patch.object(
            catalog_module.iceberg_rest_catalog,
            "list_tables",
            return_value=["exposed.operaciones_titular"],
        ):
            response = catalog_module.table_definition("operaciones_titular")

        self.assertEqual(response["format"], "iceberg")


if __name__ == "__main__":
    unittest.main()
