"""Contracts shared by the consolidation runner and transformation plugins."""

from dataclasses import dataclass
from typing import Protocol

from datamodel.modules.registry import ModuleDefinition
from pyspark.sql import DataFrame, SparkSession

from jobs.catalog.catalog_management import SPARK_CATALOG


@dataclass(frozen=True)
class ConsolidationContext:
    """Selected module and run inputs shared with a transformation."""

    spark: SparkSession
    module: ModuleDefinition
    file_date: str
    source_namespace: str

    def source(self, record_type: str) -> DataFrame:
        """Read a source through the module's declared raw-table mapping."""
        table = self.module.raw_tables[record_type]
        parts = (SPARK_CATALOG, *self.source_namespace.split("."), table)
        identifier = ".".join(f"`{part.replace('`', '``')}`" for part in parts)
        return self.spark.table(identifier)


@dataclass(frozen=True)
class ConsolidationResult:
    """Output rows and evaluated key groups, including groups rejected by validation."""

    rows: DataFrame
    replace_keys: DataFrame


class ConsolidationPlugin(Protocol):
    """A transformation registered by datamart name; persistence stays in the runner."""

    required_record_types: tuple[str, ...]

    def build(self, context: ConsolidationContext) -> ConsolidationResult:
        """Transform and validate sources, without writing the datamart."""
        ...
