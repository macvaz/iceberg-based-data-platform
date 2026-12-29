# Metadata-driven jobs

The platform uses registered table and module YAML definitions to drive reusable
jobs rather than embedding table- or module-specific assumptions in each
operation.

The **table registry** discovers packaged YAML files automatically; no Python table module
or manual registration is needed. Consumers use the existing registry API:

```python
from datamodel.tables.registry import get_table_definition, list_table_definitions

table = get_table_definition("operaciones_titular")
tables = list_table_definitions()
```

Fixed-width modules have a separate registry: **module registry**.
`ModuleDefinition` describes the physical file layout: fields, record types,
and their order. The registry discovers packaged module YAML files and resolves
each module by its YAML filename stem; it is distinct from the Iceberg table
registry:

```python
from datamodel.modules.registry import get_module_definition, list_module_definitions

module = get_module_definition("module_i")
modules = list_module_definitions()
```

For a complete module schema and examples of using it to generate table
definitions from file records, see the [CRG Module I YAML](packages/datamodel/src/datamodel/modules/crg/module_i.yml)
and the [`from_module_to_tables` notebook](notebooks/from_module_to_tables.ipynb).

## Module raw-table mapping

Each module YAML declares `module.raw_tables`, mapping detail record types to
registered raw table names. Both ingestion and its pre-load cleanup use this
mapping, without inferring table names from the application or record type.
For example, `packages/datamodel/src/datamodel/modules/gtr/module_a1.yml` declares:

```yaml
module:
  raw_tables:
    '21': gtr21
```

## Module-driven datamart consolidation

Consolidation is available only through the `jobs consolidate` subcommand. The
selected module's YAML declares which consolidation plugins run and which
datamarts they populate. `Modulo_I` declares the `operaciones_titular` plugin in
`packages/datamodel/src/datamodel/modules/crg/module_i.yml`:

```yaml
module:
  consolidations:
    - plugin: operaciones_titular
      target:
        namespace: exposed
        table: operaciones_titular
```

`jobs consolidate --date 20260910 --module Modulo_I` resolves this configuration,
reads the module's declared raw tables, runs its validations, and writes to
`exposed.operaciones_titular`. `--source-namespace` changes the namespace used for
both transformation and validation inputs; `--target-namespace` overrides the
configured destination namespaces. The date identifies staged validation output;
it does not filter the raw tables, which retain the ingestion-selected scope.
Modules without consolidation entries (currently `Modulo_A1`) are rejected
before Spark starts rather than falling back to Modulo I's transformation.

To add a datamart:

1. Declare its table schema, business key, and partition columns under
   `packages/datamodel/src/datamodel/tables/<namespace>/`.
2. Implement a plugin named after the table under
   `packages/jobs/src/jobs/consolidation/plugins/` and register it in
   `packages/jobs/src/jobs/consolidation/registry.py`.
3. Add a `module.consolidations` entry to each input module that should run it.

Plugins implement `build(context)` and declare their `required_record_types`.
They read inputs with `context.source(record_type)` and return a
`ConsolidationResult(rows, replace_keys)`; only the shared runner writes Iceberg
tables. Replacement keys must include rejected source groups so reruns remove
stale datamart rows. The `operaciones_titular` plugin preserves the existing
operation/holder aggregation and complete-operation replacement behavior.

A module can declare multiple consolidations. Plugin IDs, source requirements,
and destinations are checked before execution. Each datamart uses the shared
writer independently; the job is not a cross-datamart transaction.
