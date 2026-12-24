"""Module-agnostic ingestion dispatch."""

from __future__ import annotations

from collections.abc import Sequence
from importlib import import_module
from typing import Any

from datamodel.modules.registry import ModuleDefinition
from pyspark.sql import SparkSession

from jobs.catalog.catalog_management import SparkCatalog


def ingest(
    source: str | Sequence[str],
    module_definition: ModuleDefinition,
    *,
    namespace: str = "raw",
    mode: str = "append",
    spark: SparkSession | None = None,
    catalog: SparkCatalog | None = None,
    file_date: str | None = None,
) -> dict[str, int]:
    """Ingest one or more sources using the module's declared adapter."""
    ingestor = _load_ingestor(module_definition)
    return ingestor(
        source,
        module_definition,
        namespace=namespace,
        mode=mode,
        spark=spark,
        catalog=catalog,
        file_date=file_date,
    )


def _load_ingestor(module_definition: ModuleDefinition) -> Any:
    path = module_definition.ingestor_path
    if not path:
        raise ValueError(
            f"Module {module_definition.name!r} has no ingestor_path configured"
        )
    try:
        module_path, attribute = path.split(":", maxsplit=1)
    except ValueError as error:
        raise ValueError(
            f"Invalid ingestor_path for module {module_definition.name!r}: {path!r}"
        ) from error

    try:
        ingestor = getattr(import_module(module_path), attribute)
    except (ImportError, AttributeError) as error:
        raise ValueError(
            f"Unable to load ingestor for module {module_definition.name!r} "
            f"from {path!r}"
        ) from error
    if not callable(ingestor):
        raise TypeError(
            f"Ingestor for module {module_definition.name!r} at {path!r} "
            "is not callable"
        )
    return ingestor


__all__ = ("ingest",)
