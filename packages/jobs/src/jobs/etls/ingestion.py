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
    """Ingest one or more sources using the module application's adapter."""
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
    application = module_definition.application.lower()
    module_path = f"jobs.etls.ingestors.ingest_{application}_module"
    attribute = "ingest_module"

    try:
        ingestor = getattr(import_module(module_path), attribute)
    except (ImportError, AttributeError) as error:
        raise ValueError(
            f"Unable to load {application.upper()} ingestor for module "
            f"{module_definition.name!r} from {module_path}:{attribute}"
        ) from error
    if not callable(ingestor):
        raise TypeError(
            f"Ingestor for module {module_definition.name!r} at "
            f"{module_path}:{attribute} is not callable"
        )
    return ingestor


__all__ = ("ingest",)
