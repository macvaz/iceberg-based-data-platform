"""Compile parsed validation expressions to Spark predicates."""

from lark import Token, Tree
from pyspark.sql.column import Column
from pyspark.sql.functions import col, lit

from jobs.validations.engine.catalog import _quote_identifier
from jobs.validations.engine.parser import (
    ColumnReference,
    ParsedExpression,
    parse_expression,
)


def _literal(node: Tree) -> object:
    token = node.children[0]
    if not isinstance(token, Token):
        raise TypeError(f"Invalid literal node: {node.data}")
    value = str(token)
    if node.data == "string":
        return value[1:-1].replace("\\'", "'").replace("\\\\", "\\")
    if node.data == "number":
        return float(value) if any(char in value for char in ".eE") else int(value)
    if node.data == "true":
        return True
    if node.data == "false":
        return False
    if node.data == "null":
        return None
    raise ValueError(f"Unsupported literal: {node.data}")


def _as_column(value: object) -> Column:
    if isinstance(value, Column):
        return value
    return lit(value)


def _compile(
    node: object,
    column_names: dict[tuple[str, str], str] | None = None,
) -> Column | object:
    """Compile the parser's allowlisted expression tree to Spark Columns."""
    if isinstance(node, ColumnReference):
        attribute = node.attribute
        if column_names is not None:
            source_name = node.alias if node.alias is not None else node.table
            attribute = column_names.get((source_name, node.attribute), attribute)
        return col(_quote_identifier(attribute))
    if isinstance(node, Tree):
        name = str(node.data)
        children = [child for child in node.children if not isinstance(child, Token)]
        tokens = [child for child in node.children if isinstance(child, Token)]

        if name == "start":
            return _compile(children[0], column_names)
        if name in {"string", "number", "true", "false", "null"}:
            return _literal(node)
        if name in {"or_expr", "and_expr"}:
            left, right = map(
                _as_column,
                (
                    _compile(children[0], column_names),
                    _compile(children[1], column_names),
                ),
            )
            return left | right if name == "or_expr" else left & right
        if name == "not_expr":
            return ~_as_column(_compile(children[0], column_names))
        if name == "comparison":
            left, right = map(
                _as_column,
                (
                    _compile(children[0], column_names),
                    _compile(children[1], column_names),
                ),
            )
            operator = str(tokens[0])
            operations = {
                "=": lambda: left == right,
                "!=": lambda: left != right,
                "<>": lambda: left != right,
                "<": lambda: left < right,
                "<=": lambda: left <= right,
                ">": lambda: left > right,
                ">=": lambda: left >= right,
            }
            return operations[operator]()
        if name in {"is_null", "is_not_null"}:
            value = _as_column(_compile(children[0], column_names))
            return value.isNull() if name == "is_null" else value.isNotNull()
        if name in {"in_list", "not_in_list"}:
            value = _as_column(_compile(children[0], column_names))
            values = [_compile(child, column_names) for child in children[1:]]
            result = value.isin(values)
            return ~result if name == "not_in_list" else result
        if name in {"between", "not_between"}:
            value, lower, upper = map(
                _as_column,
                (_compile(child, column_names) for child in children),
            )
            result = value.between(lower, upper)
            return ~result if name == "not_between" else result
        if name in {"like", "not_like"}:
            value = _as_column(_compile(children[0], column_names))
            pattern = _literal(Tree("string", [tokens[-1]]))
            result = value.like(str(pattern))
            return ~result if name == "not_like" else result
        if name == "rlike":
            value = _as_column(_compile(children[0], column_names))
            pattern = _literal(Tree("string", [tokens[-1]]))
            return value.rlike(str(pattern))
        raise ValueError(f"Unsupported expression node: {name}")
    return node


def _expression_column(expression: str) -> tuple[ParsedExpression, Column]:
    """Return a parsed rule and its compiled Spark predicate."""
    parsed = parse_expression(expression)
    references = list(
        parsed.scan_values(lambda value: isinstance(value, ColumnReference))
    )
    tables = {(ref.schema, ref.table) for ref in references}
    if not tables and not parsed.bindings:
        raise ValueError("A validation expression must reference a table")
    if parsed.bindings:
        if len(set(parsed.bindings)) != len(parsed.bindings):
            raise ValueError("A validation cannot bind the same table alias twice")
        if (
            any(table not in tables for _, table in parsed.bindings)
            and len(parsed.bindings) > 1
        ):
            raise ValueError("Every joined table must be referenced by the rule")
    return parsed, _as_column(_compile(parsed.expression))
