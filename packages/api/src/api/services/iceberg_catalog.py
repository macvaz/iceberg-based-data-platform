"""Helpers for discovering tables through the Iceberg REST catalog."""

from __future__ import annotations

import json
import os
from typing import Any
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from commons.env import load_env_file


class IcebergRestCatalog:
    """Read catalog metadata from the Iceberg REST API."""

    def __init__(self, uri: str | None = None, timeout: float = 10.0) -> None:
        self.uri = uri
        self.timeout = timeout

    def _get_json(
        self, path: str, params: dict[str, str] | None = None
    ) -> dict[str, Any]:
        load_env_file()
        uri = self.uri or os.getenv("ICEBERG_CATALOG_URI", "http://127.0.0.1:8181")
        url = f"{uri.rstrip('/')}/v1/{path.lstrip('/')}"
        if params:
            url = f"{url}?{urlencode(params)}"
        request = Request(url, headers={"Accept": "application/json"})
        with urlopen(request, timeout=self.timeout) as response:
            return json.load(response)

    def _pages(self, path: str, collection: str) -> list[Any]:
        items: list[Any] = []
        page_token: str | None = None
        while True:
            params = {"pageToken": page_token} if page_token else None
            payload = self._get_json(path, params)
            items.extend(payload.get(collection, []))
            page_token = payload.get("next-page-token")
            if not page_token:
                return items

    @staticmethod
    def _namespace_path(namespace: list[str]) -> str:
        # Iceberg encodes multipart namespace components using the unit separator.
        return quote("\x1f".join(namespace), safe="")

    def list_tables(self, namespace: str | None = None) -> list[str]:
        """List namespace-qualified tables, optionally limited to one namespace."""
        namespaces = (
            [[namespace]]
            if namespace is not None
            else self._pages("namespaces", "namespaces")
        )
        tables: list[str] = []
        for catalog_namespace in namespaces:
            namespace_parts = (
                [catalog_namespace]
                if isinstance(catalog_namespace, str)
                else catalog_namespace
            )
            namespace_path = self._namespace_path(namespace_parts)
            identifiers = self._pages(
                f"namespaces/{namespace_path}/tables", "identifiers"
            )
            namespace_name = ".".join(namespace_parts)
            tables.extend(
                f"{namespace_name}.{identifier['name']}" for identifier in identifiers
            )
        return sorted(tables)


iceberg_rest_catalog = IcebergRestCatalog()
