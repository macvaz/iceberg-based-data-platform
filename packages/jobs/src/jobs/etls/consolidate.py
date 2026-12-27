"""Resolve a module's consolidation plugins and write their configured datamarts."""

from datamodel.modules.registry import ModuleDefinition
from datamodel.tables.registry import get_table_definition
from pyspark.sql import DataFrame, SparkSession

from jobs.catalog.catalog_management import SparkCatalog
from jobs.consolidation.contracts import ConsolidationContext
from jobs.consolidation.registry import get_consolidation_plugin
from jobs.date_utils import validate_file_date
from jobs.etls.commons.merge import merge_dataframe


def _validate_namespace(namespace: str) -> None:
    if not namespace or any(not part for part in namespace.split(".")):
        raise ValueError("namespace must contain non-empty identifier parts")


def consolidate_module(
    file_date: str,
    module: ModuleDefinition,
    source_namespace: str = "raw",
    target_namespace: str | None = None,
    spark: SparkSession | None = None,
) -> dict[str, DataFrame]:
    """Execute configured transformations, preserving complete replacement groups.

    The run date selects staged validation output; source scope remains the
    module's current raw tables, as in the original consolidation ETL.
    """
    validate_file_date(file_date)
    _validate_namespace(source_namespace)
    if target_namespace is not None:
        _validate_namespace(target_namespace)
    if not module.consolidations:
        raise ValueError(
            f"Consolidation not supported for module {module.display_name}: "
            "no consolidations configured"
        )

    # Resolve every plugin and destination before starting Spark or writing data.
    plan = []
    destinations = set()
    for specification in module.consolidations:
        plugin = get_consolidation_plugin(specification.plugin)
        missing = set(plugin.required_record_types) - module.raw_tables.keys()
        if missing:
            raise ValueError(
                f"Plugin {specification.plugin} requires module record types: "
                + ", ".join(sorted(missing))
            )
        definition = get_table_definition(specification.target.table)
        namespace = (
            target_namespace
            if target_namespace is not None
            else specification.target.namespace
        )
        _validate_namespace(namespace)
        destination = f"{namespace}.{definition.name}"
        if destination in destinations:
            raise ValueError(f"Duplicate consolidation destination: {destination}")
        destinations.add(destination)
        plan.append((plugin, definition, namespace, destination))

    context = ConsolidationContext(
        spark=spark if spark is not None else SparkCatalog().spark,
        module=module,
        file_date=file_date,
        source_namespace=source_namespace,
    )
    results = {}
    for plugin, definition, namespace, destination in plan:
        result = plugin.build(context)
        results[destination] = merge_dataframe(
            result.rows,
            definition,
            namespace,
            replace_keys=result.replace_keys,
        )
    return results
