"""Named domain options loaded from packaged YAML files."""

from importlib.resources import files

from commons.datamodel.tables_from_yaml import (
    domain_expressions_from_yaml,
    domain_options_from_yaml,
    fixed_values_from_yaml,
)

_EXPRESSIONS = files(__name__).joinpath("expr.yaml").read_text(encoding="utf-8")
DOMAIN_EXPRESSIONS = domain_expressions_from_yaml(_EXPRESSIONS)
FIXED_VALUES = fixed_values_from_yaml(_EXPRESSIONS)

DOMAIN_OPTIONS = {
    resource.name.removesuffix(".yaml").removesuffix(".yml"): (
        domain_options_from_yaml(resource.read_text(encoding="utf-8"))
    )
    for resource in sorted(files(__name__).iterdir(), key=lambda item: item.name)
    if resource.is_file()
    and resource.name.endswith((".yaml", ".yml"))
    and resource.name != "expr.yaml"
}

__all__ = ("DOMAIN_EXPRESSIONS", "DOMAIN_OPTIONS", "FIXED_VALUES")
