"""Explicit registry of supported datamart transformations."""

from jobs.consolidation.contracts import ConsolidationPlugin
from jobs.consolidation.plugins.operaciones_titular import OperacionesTitularPlugin

PLUGINS: dict[str, ConsolidationPlugin] = {
    "operaciones_titular": OperacionesTitularPlugin(),
}


def get_consolidation_plugin(name: str) -> ConsolidationPlugin:
    try:
        return PLUGINS[name]
    except KeyError as error:
        raise ValueError(f"Unknown consolidation plugin: {name}") from error
