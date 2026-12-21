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
`(fproceso, codigo_titular)`.
Each row contains the IDs of the rules violated by that holder in that month.
Rules that reference the same table are evaluated in one DataFrame plan. For
example, from the workspace root:

```sh
uv run --package jobs jobs validate-modules
```

If this run fails with a Comet native memory error such as
`Additional allocation failed for ExternalSorterMerge`, switch the Spark
Connect server to `baseline` mode before retrying; see `docs/docker-setup.md`.

The CSV must contain `VALIDATION_ID` and `EXPRESSION` columns. Each expression
is a row-level predicate: rows where it evaluates to false or null contribute
their validation ID to the holder/fproceso result. The job writes the grouped
results to Iceberg and does not return detailed result rows to its caller.
Tables are read from the configured `iceberg_catalog` Iceberg catalog; unqualified table
references use the `raw` namespace.
The module-level formulas target `DI001`, `DI002`, and `DI003`. `DI002` and
`DI003` provide `proceso` and `codigo_titular_riesgo`, which are written as
`fproceso` and `codigo_titular` in the results. `DI001` is operation-level and
has no holder field, so its failures are attributed to holders in `DI002` and
`DI003` by matching `codigo_entidad`, `proceso`, and `codigo_operacion`.
Operation failures without a matching holder record do not appear in this
holder-level output. A validation ID may appear on multiple source tables to
express one rule across record types. Their `MODULE_ID` is `I`; the register
type is specified by the table referenced in the expression.
For local runs, set `SPARK_LOCAL_CORES` to limit Spark's worker threads (for
example, `SPARK_LOCAL_CORES=2`); `SPARK_MASTER`, when set, takes precedence and
is passed directly to `spark-submit`.

Aliased formulas may specify explicit `LEFT [OUTER] JOIN` or `INNER JOIN`
clauses with an `ON` condition; every bound table must be joined exactly once.
Record-level validation still does not allow multi-table joins. Python callers
can use `run_formulas(spark, path)` with an existing `SparkSession` to persist
the batch results. `run_validation(spark, id, expression)` remains a lower-level
single-rule evaluator that returns a Spark DataFrame for internal use and tests.
