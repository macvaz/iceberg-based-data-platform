"""FastAPI application assembly and service health route."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI

from .routes.catalog import router as catalog_router
from .routes.queries import duckdb_query
from .routes.queries import router as queries_router
from .routes.reports import router as reports_router


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Close the retained DuckDB query connection on shutdown."""
    try:
        yield
    finally:
        duckdb_query.close()


api = FastAPI(
    title="Iceberg Catalog, Query, and Reports API",
    description=(
        "List Iceberg catalog tables, query Iceberg tables, and generate holder "
        "risk reports."
    ),
    version="0.1.0",
    lifespan=lifespan,
    openapi_tags=[
        {
            "name": "Catalog",
            "description": "List tables currently present in the Iceberg catalog.",
        },
        {"name": "Queries", "description": "Query Iceberg catalog tables."},
        {"name": "Reports", "description": "Generate holder risk reports."},
        {"name": "Health", "description": "Service health."},
    ],
)


@api.get("/health", tags=["Health"])
def health() -> dict[str, Any]:
    return {"status": "ok"}


api.include_router(catalog_router)
api.include_router(queries_router)
api.include_router(reports_router)


def main() -> None:
    uvicorn.run("api.api:api", host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()
