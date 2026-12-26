"""Helpers for application-scoped staging paths."""

from datamodel.modules.registry import get_module_definition

_APPLICATION_MODULES = {"crg": "module_i", "gtr": "module_a1"}


def application_staging_directory(application: str) -> tuple[str, str]:
    """Return the application and display-name directories for staged datasets."""
    try:
        normalized_application = application.lower()
        module_name = _APPLICATION_MODULES[normalized_application]
    except AttributeError as error:
        raise ValueError(f"Unsupported application: {application!r}") from error
    except KeyError as error:
        raise ValueError(f"Unsupported application: {application!r}") from error
    definition = get_module_definition(module_name)
    return normalized_application.upper(), definition.display_name
