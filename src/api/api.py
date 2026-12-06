"""FastAPI application assembly and service health route."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI

from .routes.catalog import router as catalog_router
from .routes.generator import router as generator_router
from .routes.queries import native_query
from .routes.queries import router as queries_router
from .routes.tables import router as tables_router
from .services.common import get_table_location, lance_catalog, list_table_names

startup_warmup: dict[str, Any] = {"status": "not_started", "tables": []}


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Optionally prewarm Lance indexes before accepting requests."""
    tables: list[dict[str, Any]] = []
    prewarm_enabled = os.getenv("LANCE_API_PREWARM", "0").lower() in {
        "1",
        "true",
        "yes",
    }

    if prewarm_enabled:
        for table_name in list_table_names():
            if lance_catalog.is_partitioned(table_name):
                tables.append(
                    {
                        "table": table_name,
                        "warmed_indexes": [],
                        "warm_up_time_ms": 0,
                        "reason": "Partitioned tables require an explicit partition value",
                    }
                )
                continue
            location = get_table_location(table_name)
            warmed, elapsed = native_query.warm_up_indexes(location)
            tables.append(
                {
                    "table": table_name,
                    "warmed_indexes": warmed,
                    "warm_up_time_ms": elapsed * 1000,
                }
            )
        startup_warmup.update(status="completed", tables=tables)
    else:
        startup_warmup.update(
            status="disabled",
            tables=tables,
            reason="Set LANCE_API_PREWARM=1 to preload indexes at startup",
        )
    yield


api = FastAPI(
    title="TableDefinition-driven Lance API",
    description="TableDefinition discovery, table operations, and indexed Lance queries.",
    version="0.1.0",
    lifespan=lifespan,
    openapi_tags=[
        {
            "name": "Catalog",
            "description": "List available table definitions and registered tables.",
        },
        {
            "name": "Table management",
            "description": "Register tables, update indexes, and delete tables.",
        },
        {"name": "Queries", "description": "Query registered Lance tables."},
        {
            "name": "Data generator",
            "description": "Generate synthetic data for registered tables.",
        },
        {"name": "Health", "description": "Service health and startup status."},
    ],
)


@api.get("/health", tags=["Health"])
def health() -> dict[str, Any]:
    return {"status": "ok", "warmup": startup_warmup}


api.include_router(catalog_router)
api.include_router(tables_router)
api.include_router(queries_router)
api.include_router(generator_router)


def main() -> None:
    uvicorn.run("api.api:api", host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()
