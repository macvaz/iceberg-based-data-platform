"""REST API for querying Lance datasets."""

from __future__ import annotations

import os
import re
from contextlib import asynccontextmanager
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException, Query

from commons.lance.catalog import LanceCatalog
from commons.lance.table_metadata import get_table_metadata

from .models import QueryResponse
from .queries.native import NativeQuery

DATASET_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
CATALOG_NAMESPACE = os.getenv("LANCE_CATALOG_NAMESPACE", "curated")

native_query = NativeQuery()
lance_catalog = LanceCatalog(CATALOG_NAMESPACE)
startup_warmup: dict[str, Any] = {"status": "not_started", "datasets": []}


@asynccontextmanager
async def lifespan(_: FastAPI):
    """Optionally prewarm Lance indexes before accepting requests."""
    datasets: list[dict[str, Any]] = []
    prewarm_enabled = os.getenv("LANCE_API_PREWARM", "0").lower() in {
        "1",
        "true",
        "yes",
    }

    if prewarm_enabled:
        for dataset_name in list_dataset_names():
            if lance_catalog.is_partitioned(dataset_name):
                datasets.append(
                    {
                        "dataset": dataset_name,
                        "warmed_indexes": [],
                        "warm_up_time_ms": 0,
                        "reason": "Partitioned datasets require an explicit partition value",
                    }
                )
                continue
            location = get_dataset_location(dataset_name)
            warmed, elapsed = native_query.warm_up_indexes(location)
            datasets.append(
                {
                    "dataset": dataset_name,
                    "warmed_indexes": warmed,
                    "warm_up_time_ms": elapsed * 1000,
                }
            )
        startup_warmup.update(status="completed", datasets=datasets)
    else:
        startup_warmup.update(
            status="disabled",
            datasets=datasets,
            reason="Set LANCE_API_PREWARM=1 to preload indexes at startup",
        )
    yield


api = FastAPI(
    title="Lance Dataset API",
    description="Schema discovery and indexed lookups for Lance datasets.",
    version="0.1.0",
    lifespan=lifespan,
)


@api.get("/health")
def health() -> dict[str, Any]:
    return {"status": "ok", "warmup": startup_warmup}


@api.get("/datasets")
def list_datasets() -> dict[str, list[str]]:
    return {"datasets": list_dataset_names()}


@api.get("/datasets/{dataset_name}/schema")
def dataset_schema(dataset_name: str) -> dict[str, Any]:
    if lance_catalog.is_partitioned(dataset_name):
        location = lance_catalog.get_location(dataset_name)
        schema = get_table_metadata(dataset_name, CATALOG_NAMESPACE).schema
    else:
        location = get_dataset_location(dataset_name)
        schema = native_query.get_dataset(location).schema
    fields = [
        {"name": field.name, "type": str(field.type), "nullable": field.nullable}
        for field in schema
    ]
    return {"dataset": dataset_name, "path": location, "fields": fields}


def execute_query(
    dataset_name: str,
    index_names: list[str],
    raw_values: list[str],
    requested_columns: list[str] | None,
    limit: int,
) -> QueryResponse:
    column_values: dict[str, object] = {}
    for column, raw_value in zip(index_names, raw_values, strict=True):
        if not raw_value:
            raise HTTPException(
                status_code=422, detail=f"The value for '{column}' must not be empty"
            )
        try:
            column_values[column] = native_query.parse_column_value(column, raw_value)
        except SystemExit as error:
            raise HTTPException(status_code=422, detail=str(error)) from error

    location = get_dataset_location(dataset_name, column_values)
    dataset = native_query.get_dataset(location)

    for column in index_names:
        if column not in dataset.schema.names:
            raise HTTPException(
                status_code=422, detail=f"Unknown condition column: {column}"
            )

    lance_filter = native_query.build_lance_filter(column_values)

    columns = (
        None if requested_columns is None else list(dict.fromkeys(requested_columns))
    )
    if columns is not None:
        unknown = [column for column in columns if column not in dataset.schema.names]
        if unknown:
            raise HTTPException(
                status_code=422, detail=f"Unknown columns: {', '.join(unknown)}"
            )

    table, elapsed = native_query.query_lance(
        dataset_path=location,
        column_values=column_values,
        indexes=index_names,
        fields=columns,
        limit=limit,
    )

    return QueryResponse(
        dataset=dataset_name,
        lance_filter=lance_filter,
        execution_time_ms=elapsed * 1000,
        row_count=table.num_rows,
        column_count=table.num_columns,
        estimated_size_bytes=table.nbytes,
        columns=table.column_names,
        rows=table.to_pylist(),
    )


@api.get("/datasets/{dataset_name}/query")
def query_dataset_get(
    dataset_name: str,
    indexes: str = Query(..., description="Comma-separated condition columns"),
    values: str = Query(
        ..., description="Comma-separated values in index-column order"
    ),
    fields: str = Query("*", description="Comma-separated returned columns, or '*'"),
    limit: int = Query(100, ge=1, le=10_000),
) -> QueryResponse:
    index_names = [item.strip() for item in indexes.split(",") if item.strip()]
    raw_values = [item.strip() for item in values.split(",") if item.strip()]
    if not index_names:
        raise HTTPException(
            status_code=422, detail="indexes must contain at least one column"
        )
    if len(index_names) != len(raw_values):
        raise HTTPException(
            status_code=422,
            detail="indexes and values must contain the same number of items",
        )
    if len(index_names) != len(set(index_names)):
        raise HTTPException(
            status_code=422, detail="indexes must not contain duplicate columns"
        )

    requested_columns = None
    if fields.strip() != "*":
        requested_columns = [item.strip() for item in fields.split(",") if item.strip()]
        if not requested_columns:
            raise HTTPException(
                status_code=422, detail="fields must contain column names or '*'"
            )

    return execute_query(
        dataset_name,
        index_names,
        raw_values,
        requested_columns,
        limit,
    )


def normalize_dataset_name(table_name: str) -> str:
    name = table_name.strip().strip("/")
    prefix = f"{CATALOG_NAMESPACE}/"
    if name.startswith(prefix):
        name = name[len(prefix) :]
    elif name.startswith(f"{CATALOG_NAMESPACE}."):
        name = name[len(CATALOG_NAMESPACE) + 1 :]
    return name.removesuffix(".lance")


def list_dataset_names() -> list[str]:
    names = {
        normalize_dataset_name(name)
        for name in lance_catalog.list_tables()
        if normalize_dataset_name(name)
    }
    return sorted(name for name in names if DATASET_NAME_PATTERN.fullmatch(name))


def validate_dataset_name(dataset_name: str) -> None:
    if not DATASET_NAME_PATTERN.fullmatch(dataset_name):
        raise HTTPException(status_code=400, detail="Invalid dataset name")


def get_dataset_location(
    dataset_name: str,
    column_values: dict[str, object] | None = None,
) -> str:
    validate_dataset_name(dataset_name)
    if dataset_name not in list_dataset_names():
        raise HTTPException(
            status_code=404, detail=f"Lance dataset not found: {dataset_name}"
        )
    try:
        if lance_catalog.is_partitioned(dataset_name):
            if column_values is None:
                raise HTTPException(
                    status_code=400,
                    detail=f"Partition value is required for dataset: {dataset_name}",
                )
            _, partition_value = lance_catalog.get_partition_value(
                dataset_name, column_values
            )
            return lance_catalog.get_partition_location(
                dataset_name, partition_value
            )
        return lance_catalog.get_location(dataset_name)
    except (RuntimeError, ValueError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error


def main() -> None:
    uvicorn.run("api.api:api", host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()
