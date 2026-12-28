# File-based pipeline fixtures

Small, synthetic Module I (CRG) and Module A1 (GTR) datasets. All inputs and
expected outputs are local files; no reports, S3, database, or catalog is needed.

- `modules/CRG/20261224/`: fixed-width Module I input, with ten complete
  DI001/DI002/DI003 operation groups plus a header and trailer (32 lines).
- `modules/GTR/20261224/`: fixed-width Module A1 input, with ten type-21
  records plus a header and trailer (12 lines).
- `tmp/20261224/{CRG/Modulo_I,GTR/Modulo_A1}/`: expected prepared declarations
  and empty invalid-declaration datasets.
- `raw/`: expected ingested `di001`, `di002`, `di003`, and `gtr21` tables,
  with ten rows each.
- `exposed/operaciones_titular.parquet`: expected operation/holder risk
  transformation of the three CRG raw datasets (17 rows). Three operations
  combine direct and indirect risk for the same holder/intervention; the other
  seven retain separate intervention rows.

Inputs use the fixed-width generator's dataframe builder with seed `42`,
entity `0049`, submission `7`, and processing date `20261224`. Trailing spaces
in the text files are significant (500 columns for CRG; 700 for GTR).

Each `.parquet` is a single, checked-in Parquet file, readable directly with
Spark or PyArrow. Compare rows without relying on physical order, preserving
column types, nulls, and reserved-field spaces. Prepared declarations retain
`orden_linea` to describe source order. The exposed `fecha_hora` is fixed at
`2026-12-24 00:00:00` UTC; normalize that runtime-generated column when comparing
transformation results. The exposed fixture covers the dataframe transformation,
not catalog replacement or the validation plugin's storage integration.
