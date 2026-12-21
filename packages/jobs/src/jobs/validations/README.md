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
  `T(table).attribute` (defaulting to schema `raw`) or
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

The `validate-modules` command evaluates the built-in module-level formula CSV
against its referenced Spark/Iceberg tables and replaces
`modeled.resultado_validaciones` with one row per failing
`(fproceso, codigo_titular)` or uncovered operation.
Each row contains the IDs of the rules violated by that holder in that month.
Rules that reference the same table are evaluated in one DataFrame plan. For
example, from the workspace root:

```sh
uv run --package jobs jobs validate-modules
```

If this run fails with a Comet native memory error such as
`Additional allocation failed for ExternalSorterMerge`, switch the Spark
Connect server to `baseline` mode before retrying; see `docs/docker-setup.md`.

The formula CSV must contain `VALIDATION_ID` and `EXPRESSION` columns. Each
expression is a row-level predicate: rows where it evaluates to false or null
contribute their validation ID to the result. An optional `RELATION_ID` column
references a named join in a sibling `<formula-stem>-relations.csv` manifest.
The manifest contains `RELATION_ID`, `RELATION_EXPRESSION`, `OWNER_ALIAS`, and
`ATTRIBUTION` (`holder` or `operation`). Relation expressions define reusable
joins; formulas referencing them are checked against the joined rows and
failures are attributed to the designated owner. The job writes grouped results
to Iceberg and does not return detailed result rows to its caller.
Tables are read from the configured `iceberg_catalog` Iceberg catalog; unqualified table
references use the `raw` namespace.
The module-level formulas target `DI001`, `DI002`, and `DI003`. `DI002` and
`DI003` provide `proceso` and `codigo_titular_riesgo`, which are written as
`fproceso` and `codigo_titular` in the results. `DI001` is operation-level and
has no holder field. The Module I `ML003` relations enforce coverage in both
directions by matching `codigo_entidad`, `proceso`, and `codigo_operacion`:
orphan `DI002`/`DI003` rows are attributed to their holders, while uncovered
`DI001` operations are attributed at operation grain when neither holder table
has a match. Since the result schema has no operation-key column, the latter
use `codigo_titular` values of the form
`__operation__:<codigo_entidad>:<codigo_operacion>`. `DI002` or `DI003` coverage
is sufficient. A validation ID may appear on multiple relations to express one
rule across record types. Module-level formulas have `MODULE_ID` `I`.
For local runs, set `SPARK_LOCAL_CORES` to limit Spark's worker threads (for
example, `SPARK_LOCAL_CORES=2`); `SPARK_MASTER`, when set, takes precedence and
is passed directly to `spark-submit`.

Aliased formulas may specify explicit `LEFT [OUTER] JOIN` or `INNER JOIN`
clauses with an `ON` condition; every bound table must be joined exactly once.
Record-level validation still does not allow multi-table joins. Python callers
can use `run_formulas(spark, path)` with an existing `SparkSession` to persist
the batch results. `run_validation(spark, id, expression)` remains a lower-level
single-rule evaluator that returns a Spark DataFrame for internal use and tests.
