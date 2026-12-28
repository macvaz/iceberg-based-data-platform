"""Parser for validation expressions."""

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import TypeGuard, overload

from lark import Lark, Token, Transformer, v_args
from lark.exceptions import VisitError
from lark.tree import Tree

DEFAULT_SCHEMA = "raw"


@dataclass(frozen=True)
class ColumnReference:
    """A table column referenced by an expression."""

    schema: str
    table: str
    attribute: str
    alias: str | None = None


def is_column_reference(value: object) -> TypeGuard[ColumnReference]:
    """Return whether a scanned expression value is a column reference."""
    return isinstance(value, ColumnReference)


@dataclass(frozen=True)
class JoinClause:
    """A table alias and the condition used to join it to prior aliases."""

    kind: str
    alias: str
    condition: Tree


@dataclass(frozen=True)
class ParsedExpression:
    """A validation predicate and any aliased source tables/joins it needs."""

    expression: Tree
    bindings: tuple[tuple[str, tuple[str, str]], ...] = ()
    joins: tuple[JoinClause, ...] = ()

    @overload
    def scan_values[T](
        self, predicate: Callable[[object], TypeGuard[T]]
    ) -> Iterator[T]: ...

    @overload
    def scan_values(self, predicate: Callable[[object], bool]) -> Iterator[object]: ...

    def scan_values(self, predicate: Callable[[object], bool]) -> Iterator[object]:
        """Scan the check expression and join conditions for matching values."""
        nodes = [self.expression, *(join.condition for join in self.joins)]
        return (value for node in nodes for value in node.scan_values(predicate))


@dataclass(frozen=True)
class _AliasReference:
    alias: str
    attribute: str


class _ReferenceTransformer(Transformer[Token, ParsedExpression]):
    def qualified_table(self, children: list[Token]) -> tuple[str, str]:
        return str(children[0]), str(children[1])

    def unqualified_table(self, children: list[Token]) -> tuple[str, str]:
        return DEFAULT_SCHEMA, str(children[0])

    def table_source(self, children: list[tuple[str, str]]) -> tuple[str, str]:
        return children[0]

    @v_args(inline=True)
    def table_binding(
        self, alias: Token, table: tuple[str, str]
    ) -> tuple[str, tuple[str, str]]:
        return str(alias), table

    def left_join(self, _children: list[object]) -> str:
        return "left"

    def inner_join(self, _children: list[object]) -> str:
        return "inner"

    @v_args(inline=True)
    def join_clause(self, kind: str, alias: Token, condition: Tree) -> JoinClause:
        return JoinClause(str(kind), str(alias), condition)

    @v_args(inline=True)
    def column_ref(self, table_source: tuple[str, str], attribute: Token) -> ColumnReference:
        schema, table = table_source
        return ColumnReference(schema, table, str(attribute))

    def alias_ref(self, children: list[Token]) -> _AliasReference:
        return _AliasReference(str(children[0]), str(children[1]))

    def start(self, children: list[ParsedExpression | Tree]) -> ParsedExpression:
        parsed = children[0]
        if isinstance(parsed, ParsedExpression):
            return parsed
        return ParsedExpression(parsed)

    def aliased_expression(
        self, children: list[tuple[str, tuple[str, str]] | JoinClause | Tree]
    ) -> ParsedExpression:
        bindings = []
        joins = []
        expression = None
        for child in children:
            if isinstance(child, JoinClause):
                joins.append(child)
            elif isinstance(child, Tree):
                expression = child
            else:
                bindings.append(child)

        aliases: dict[str, tuple[str, str]] = {}
        for alias, table in bindings:
            if alias in aliases:
                raise ValueError(f"Duplicate table alias: {alias}")
            aliases[alias] = table
        if not bindings or expression is None:
            raise ValueError("An aliased validation requires tables and a check")

        joined_aliases = {bindings[0][0]}
        resolved_joins = []
        for join in joins:
            if join.alias not in aliases:
                raise ValueError(f"Unknown table alias: {join.alias}")
            if join.alias in joined_aliases:
                raise ValueError(f"Table alias joined more than once: {join.alias}")
            condition = _resolve_alias_references(join.condition, aliases)
            used_aliases = {
                reference.alias
                for reference in condition.scan_values(
                    is_column_reference
                )
            }
            available_aliases = joined_aliases | {join.alias}
            if not used_aliases <= available_aliases:
                raise ValueError(
                    "A join condition may reference only previously joined "
                    "aliases and its target alias"
                )
            resolved_joins.append(JoinClause(join.kind, join.alias, condition))
            joined_aliases.add(join.alias)
        if joined_aliases != set(aliases):
            raise ValueError("Every table alias must be joined")

        return ParsedExpression(
            _resolve_alias_references(expression, aliases),
            tuple(bindings),
            tuple(resolved_joins),
        )


@overload
def _resolve_alias_references(
    node: Tree, aliases: dict[str, tuple[str, str]]
) -> Tree: ...


@overload
def _resolve_alias_references(
    node: object, aliases: dict[str, tuple[str, str]]
) -> object: ...


def _resolve_alias_references(
    node: object, aliases: dict[str, tuple[str, str]]
) -> object:
    if isinstance(node, _AliasReference):
        try:
            schema, table = aliases[node.alias]
        except KeyError:
            raise ValueError(f"Unknown table alias: {node.alias}") from None
        return ColumnReference(schema, table, node.attribute, node.alias)
    if isinstance(node, Tree):
        return Tree[object](
            node.data,
            [_resolve_alias_references(child, aliases) for child in node.children],
            meta=node.meta,
        )
    return node


@lru_cache(maxsize=1)
def _parser() -> Lark:
    grammar = Path(__file__).with_name("grammar.lark").read_text(encoding="utf-8")
    return Lark(grammar, parser="lalr", start="start")


def parse_expression(expression: str) -> ParsedExpression:
    """Parse an expression into a Lark tree with normalized column references.

    References written as ``T(table).attribute`` are interpreted in the
    ``raw`` schema. Explicit references use ``T(schema.table).attribute``.
    Expressions can bind tables with ``WITH alias AS T(table) CHECK ...``.
    Multiple aliases require explicit ``JOIN ... ON ...`` clauses.
    """
    parsed = _parser().parse(expression)
    try:
        return _ReferenceTransformer().transform(parsed)
    except VisitError as error:
        if isinstance(error.orig_exc, ValueError):
            raise error.orig_exc from None
        raise
