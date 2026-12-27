"""Load formula rules and declarative table relationships."""

import csv
from dataclasses import dataclass
from pathlib import Path

from datamodel.tables.registry import list_table_definitions

from jobs.validations.engine.parser import ParsedExpression, parse_expression

REQUIRED_COLUMNS = ("VALIDATION_ID", "EXPRESSION")


@dataclass(frozen=True)
class _FormulaRule:
    validation_id: str
    expression: str
    relation_id: str | None = None


@dataclass(frozen=True)
class _Relation:
    relation_id: str
    expression: ParsedExpression
    owner_alias: str
    attribution: str


def _load_formula_rules(
    formulas_csv: str | Path, *, module_id: str | None = None
) -> list[_FormulaRule]:
    """Read formulas, including optional relation references."""
    path = Path(formulas_csv)
    with path.open(newline="", encoding="utf-8") as formulas_file:
        reader = csv.DictReader(formulas_file, delimiter=";")
        if reader.fieldnames is None:
            raise ValueError(f"Formula CSV has no header: {path}")
        missing = set(REQUIRED_COLUMNS) - set(reader.fieldnames)
        if missing:
            raise ValueError(
                f"Formula CSV is missing required column(s): {', '.join(sorted(missing))}"
            )
        if module_id is not None and "MODULE_ID" not in reader.fieldnames:
            raise ValueError("Module-scoped formula CSV requires MODULE_ID")
        formula_rows = list(reader)

    if not formula_rows:
        raise ValueError(f"Formula CSV contains no validations: {path}")
    formulas = []
    for line_number, formula in enumerate(formula_rows, start=2):
        if (
            module_id is not None
            and (formula.get("MODULE_ID") or "").strip() != module_id
        ):
            continue
        validation_id = (formula.get("VALIDATION_ID") or "").strip()
        expression = (formula.get("EXPRESSION") or "").strip()
        if not validation_id or not expression:
            raise ValueError(
                f"Formula CSV line {line_number} requires VALIDATION_ID and EXPRESSION"
            )
        relation_id = (formula.get("RELATION_ID") or "").strip() or None
        formulas.append(_FormulaRule(validation_id, expression, relation_id))
    if not formulas:
        raise ValueError(f"No validations configured for module ID {module_id!r}")
    return formulas


def _load_relations() -> dict[str, _Relation]:
    """Build named joins from the relationships declared on table definitions."""
    relations: dict[str, _Relation] = {}
    for source in list_table_definitions():
        for relationship in source.relationships:
            relation_id = relationship.id
            if relation_id in relations:
                raise ValueError(f"Duplicate relation ID: {relation_id}")

            source_alias = source.name.lower()
            bindings = [f"{source_alias} AS T({source.name})"]
            joins = []
            for target in relationship.targets:
                target_alias = target.table.lower()
                bindings.append(f"{target_alias} AS T({target.table})")
                conditions = " AND ".join(
                    f"{source_alias}.{source_field} = {target_alias}.{target_field}"
                    for field in target.join_fields
                    for source_field, target_field in (
                        ((field, field),) if isinstance(field, str) else (field,)
                    )
                )
                joins.append(
                    f"{target.join_type.upper()} JOIN {target_alias} ON {conditions}"
                )

            # Relationship metadata remains declarative; this DSL is assembled
            # only at runtime to reuse the validation parser/compiler.
            expression = f"WITH {', '.join(bindings)} {' '.join(joins)} CHECK TRUE"
            parsed = parse_expression(expression)
            relations[relation_id] = _Relation(
                relation_id, parsed, source_alias, relationship.attribution
            )
    if not relations:
        raise ValueError("Table definitions contain no relationships")
    return relations


def load_formulas(formulas_csv: str | Path) -> list[tuple[str, str]]:
    """Read formulas as ID/expression pairs for record-level callers."""
    return [
        (rule.validation_id, rule.expression)
        for rule in _load_formula_rules(formulas_csv)
    ]
