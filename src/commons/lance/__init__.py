"""Lance-specific dataset utilities."""

from typing import Any

from .delete_table import delete_lance_table
from .table_metadata import PartitionColumn, TableMetadata

__all__ = [
    "LanceCatalog",
    "PartitionColumn",
    "TableMetadata",
    "build_catalog",
    "delete_lance_table",
    "get_lance_storage_options",
    "load_env_file",
    "required_env",
]


def __getattr__(name: str) -> Any:
    """Load catalog symbols lazily to avoid datamodel/catalog import cycles."""
    if name in {"LanceCatalog", "build_catalog", "get_lance_storage_options", "load_env_file", "required_env"}:
        from . import catalog

        return getattr(catalog, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
