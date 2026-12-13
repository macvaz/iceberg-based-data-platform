# Validation formulas

This directory contains validation rules and documents the initial technology
choices for interpreting and executing them. The choices are intentionally
simple and can be revisited as requirements evolve.

## Formula language

- Use [Lark](https://lark-parser.readthedocs.io/) to parse formulas into an
  explicit representation, such as an AST.
- Keep the grammar and parser in `jobs.validations` initially, since validation
  execution belongs to the jobs package.
- Do not evaluate formulas as arbitrary Python or SQL. Define and allowlist the
  supported operations.
- Formula CSV files live in `jobs/validations/formulas/`.

If another package, such as the API, needs to parse or inspect formulas, move
the shared language layer (grammar, parser, and formula representation) into a
shared package. Keep Spark-specific evaluation and execution in `jobs`. If the
API only stores or returns formula text, it does not need the parser dependency.

## Dependency ordering

Formulas may depend on other validation results, so execute them in dependency
order using a directed acyclic graph.

- Start with Python's standard-library `graphlib.TopologicalSorter`; the
  project requires Python 3.12, so no additional graph dependency is needed.
- This is expected to be sufficient for up to roughly 2,000 rules. Reconsider
  an external graph library only if richer graph algorithms are needed or
  profiling shows graph processing is a bottleneck.
- Detect and report cycles rather than attempting to execute cyclic rules.
- For reproducible execution, process ready rules in a stable order (for
  example, sort each batch returned by the sorter).
