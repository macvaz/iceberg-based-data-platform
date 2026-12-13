"""FastAPI application assembly and service health route."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI

from .routes.catalog import router as catalog_router
from .routes.generator import router as generator_router
from .routes.queries import iceberg_query
from .routes.queries import router as queries_router
from .routes.tables import router as tables_router


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Close the retained Iceberg query connection on shutdown."""
    try:
        yield
    finally:
        iceberg_query.close()


api = FastAPI(
    title="TableDefinition-driven Iceberg API",
    description="TableDefinition discovery, table operations, and Iceberg queries.",
    version="0.1.0",
    lifespan=lifespan,
    openapi_tags=[
        {
            "name": "Catalog",
            "description": "List available table definitions and registered tables.",
        },
        {
            "name": "Table management",
            "description": "Register and delete Iceberg tables.",
        },
        {"name": "Queries", "description": "Query registered Iceberg tables."},
        {
            "name": "Data generator",
            "description": "Generate synthetic data for registered tables.",
        },
        {"name": "Health", "description": "Service health."},
    ],
)


@api.get("/health", tags=["Health"])
def health() -> dict[str, Any]:
    return {"status": "ok"}


api.include_router(catalog_router)
api.include_router(tables_router)
api.include_router(queries_router)
api.include_router(generator_router)


def main() -> None:
    uvicorn.run("api.api:api", host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()
