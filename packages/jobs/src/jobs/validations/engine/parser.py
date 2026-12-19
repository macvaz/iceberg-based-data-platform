"""Parser for validation expressions."""

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from lark import Lark, Token, Transformer
from lark.exceptions import VisitError
from lark.tree import Tree

DEFAULT_SCHEMA = "curated"


@dataclass(frozen=True)
class ColumnReference:
    """A table column referenced by an expression."""

    schema: str
    table: str
    attribute: str


@dataclass(frozen=True)
class _AliasReference:
    alias: str
    attribute: str


class _ReferenceTransformer(Transformer):
    def qualified_table(self, children: list[Token]) -> tuple[str, str]:
        return str(children[0]), str(children[1])

    def unqualified_table(self, children: list[Token]) -> tuple[str, str]:
        return DEFAULT_SCHEMA, str(children[0])

    def table_source(self, children: list[tuple[str, str]]) -> tuple[str, str]:
        return children[0]

    def table_binding(
        self, children: list[Token | tuple[str, str]]
    ) -> tuple[str, tuple[str, str]]:
        return str(children[0]), children[1]

    def column_ref(
        self, children: list[tuple[str, str] | Token]
    ) -> ColumnReference:
        (schema, table), attribute = children
        return ColumnReference(schema, table, str(attribute))

    def alias_ref(self, children: list[Token]) -> _AliasReference:
        return _AliasReference(str(children[0]), str(children[1]))

    def aliased_expression(self, children: list[object]) -> Tree:
        *bindings, expression = children
        aliases: dict[str, tuple[str, str]] = {}
        for alias, table in bindings:
            if alias in aliases:
                raise ValueError(f"Duplicate table alias: {alias}")
            aliases[alias] = table
        return _resolve_alias_references(expression, aliases)


def _resolve_alias_references(
    node: object, aliases: dict[str, tuple[str, str]]
) -> Tree | ColumnReference | object:
    if isinstance(node, _AliasReference):
        try:
            schema, table = aliases[node.alias]
        except KeyError:
            raise ValueError(f"Unknown table alias: {node.alias}") from None
        return ColumnReference(schema, table, node.attribute)
    if isinstance(node, Tree):
        return Tree(
            node.data,
            [_resolve_alias_references(child, aliases) for child in node.children],
            meta=node.meta,
        )
    return node


@lru_cache(maxsize=1)
def _parser() -> Lark:
    grammar = Path(__file__).with_name("grammar.lark").read_text(encoding="utf-8")
    return Lark(grammar, parser="lalr", start="start")


def parse_expression(expression: str) -> Tree:
    """Parse an expression into a Lark tree with normalized column references.

    References written as ``T(table).attribute`` are interpreted in the
    ``curated`` schema. Explicit references use ``T(schema.table).attribute``.
    Expressions can bind tables with ``WITH alias AS T(table) CHECK ...`` and
    use ``alias.attribute`` references inside the check expression.
    """
    parsed = _parser().parse(expression)
    try:
        return _ReferenceTransformer().transform(parsed)
    except VisitError as error:
        if isinstance(error.orig_exc, ValueError):
            raise error.orig_exc from None
        raise
