# File-based pipeline fixtures

Small, synthetic Module I (CRG) and Module A1 (GTR) datasets. All inputs and
expected outputs are local files; no reports, S3, database, or catalog is needed.

- `modules/CRG/20261224/`: fixed-width Module I inputs for multiple presenters,
  each with ten complete DI001/DI002/DI003 operation groups plus a header and
  trailer (32 lines per file).
- `modules/GTR/20261224/`: fixed-width Module A1 inputs for multiple presenters,
  each with ten type-21 records plus a header and trailer (12 lines per file).
- `tmp/20261224/{CRG/Modulo_I,GTR/Modulo_A1}/`: expected prepared declarations
  and empty invalid-declaration datasets.
- `raw/`: expected ingested `di001`, `di002`, and `di003` tables for both
  presenters (20 rows each), plus `gtr21` for both presenters (20 rows total).
- `exposed/operaciones_titular.csv`: expected operation/holder risk
  transformation of the three CRG raw datasets for both entities (34 rows).
  Per entity, three operations combine direct and indirect risk for the same
  holder/intervention; the other seven retain separate intervention rows.

Inputs use the fixed-width generator's dataframe builder with seed `42`,
submission `7`, and processing date `20261224`. Each file uses the identifiers
for its presenter; the CRG header also contains the presenter's name. Trailing
spaces in the text files are significant (500 columns for CRG; 700 for GTR).

The prepared declarations, raw tables, and exposed table are semicolon-delimited
CSV files. Tests read them with explicit Spark schemas so types, nulls, and
reserved-field spaces are preserved. Prepared declarations retain `orden_linea`
to describe source order. The exposed `fecha_hora` is fixed at
`2026-12-24 00:00:00` UTC; normalize that runtime-generated column when comparing
transformation results. Ingestion tests convert declaration CSVs to temporary
Parquet inputs because the production ingestion path expects Parquet. The
exposed fixture covers the dataframe transformation, not catalog replacement or
the validation plugin's storage integration.
