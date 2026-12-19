# Validation rules

This directory contains validation rules and documents the initial technology
choices for interpreting and executing them. The choices are intentionally
simple and can be revisited as requirements evolve.

## Expressions

- Use [Lark](https://lark-parser.readthedocs.io/) to parse expressions into an
  explicit representation, such as an AST.
- Keep the grammar and parser in `jobs.validations.engine` initially, since
  validation execution belongs to the jobs package.
- The grammar is in `engine/grammar.lark`; use `parse_expression` from
  `engine/parser.py` to parse an expression. Table references use
  `T(table).attribute` (defaulting to schema `curated`) or
  `T(schema.table).attribute`. To avoid repeating table references, expressions
  may bind one or more aliases, for example:
  `WITH ar AS T(table), customer AS T(schema.table) CHECK ...`. Refer to their
  columns as `alias.attribute` inside the check expression. Both direct
  references and aliases are supported, including together in the same
  expression.
- Do not evaluate expressions as arbitrary Python or SQL. Define and allowlist
  the supported operations. The grammar currently supports comparisons,
  `IS [NOT] NULL`, `IN`, `BETWEEN`, `LIKE`, and boolean `NOT`/`AND`/`OR`.
- CSV formulas live in `jobs/validations/formulas/`; their expression text is
  stored in the `EXPRESSION` column. Files use `;` as the field separator, so
  expression values need no quoting for embedded commas.

If another package, such as the API, needs to parse or inspect expressions,
move the shared language layer (grammar, parser, and expression representation)
into a shared package. Keep Spark-specific evaluation and execution in `jobs`.
If the API only stores or returns expression text, it does not need the parser
dependency.

## Execute validations

The `validation` command takes a semicolon-delimited formula CSV and executes
each `EXPRESSION` against its referenced Spark/Iceberg table. For example, from
the workspace root:

```sh
uv run --package jobs jobs validation \
  packages/jobs/src/jobs/validations/formulas/intra-module.csv
```

The CSV must contain `VALIDATION_ID` and `EXPRESSION` columns. Each expression
is a row-level predicate: rows where it evaluates to false or null are reported
as failures, and the command exits non-zero if any rows fail. Tables are read
from the configured `lake` Iceberg catalog; unqualified table references use
the `curated` namespace.

The current expression language does not specify join conditions. A formula
must therefore reference exactly one distinct table; multi-table formulas are
rejected rather than cross-joined or joined using inferred keys. Python callers
can use `run_formulas(spark, path)` or `run_validation(spark, id, expression)`
with an existing `SparkSession`.
