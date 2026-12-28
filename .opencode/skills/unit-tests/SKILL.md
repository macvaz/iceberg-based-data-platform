---
name: Unit Tests
description: Use when creating, changing, or reviewing unit or integration tests in this repository. Prioritize local, file-driven, data-oriented integration tests. Reserve fully isolated unit tests for business transformations and logic.
---

# Writing data-oriented tests

Write tests that a maintainer can understand by reading them once: recognizable
input, one meaningful action, and a clear expected result. Prefer straightforward
code over clever abstractions or a large number of artificial cases.

Locate the repository root first. The paths below are relative to that root.

## Choose the right kind of test

**File-driven, data-oriented integration testing is the default and the priority.**
Exercise real processing code with small source files and compare the resulting
data against checked-in expected files. Prefer coverage of a meaningful pipeline
stage or business scenario over a unit test for every method.

**Pure unit tests are reserved for business-oriented transformations and logic.**
In those tests, mock all collaborators outside the business behavior under test:
storage, catalogs, clients, orchestration services, and other dependency objects.
Do not perform filesystem or network I/O, start Spark, or execute a pipeline in a
pure unit test. Never mock the business logic being tested or replace assertions
about its result with assertions about mock calls.

Tests that read fixtures, execute real Spark transformations, or write local
Parquet files are integration tests, even when they live under
`packages/jobs/tests/`. Do not describe them as fully isolated unit tests.
Infrastructure and wiring normally receive coverage through those integration
tests, not additional mock-heavy unit tests with no business outcome.

## Start with an existing example

Read the implementation, the nearest tests, and their `conftest.py` before adding
anything. For Spark jobs, use these as reference:

- `packages/jobs/tests/test_prepare_declarations.py`: source files to prepared Parquet.
- `packages/jobs/tests/test_module_i_ingestion.py`: prepared Parquet to raw tables.
- `packages/jobs/tests/test_operaciones_titular.py`: raw tables to exposed output.
- `packages/jobs/tests/test_reports.py`: reports using the exposed fixture as input.
- `packages/jobs/tests/conftest.py`: shared Spark session and comparison helpers.
- `fixtures/README.md` and README section 3.4: fixture contents and conventions.

Extend the closest existing test file. Create a new `test_<subject>.py` only when
testing a new subject. Do not rewrite unrelated tests or production code.

## Keep the test readable

- Use plain pytest functions and ordinary `assert` statements.
- Name tests after behavior, such as `test_invalid_fixture_detail_is_not_written`.
- Keep setup, action, and assertions visibly separate with blank lines.
- Give variables domain names or simple names such as `source`, `actual`, and
  `expected`; avoid generic scenario objects and configuration dictionaries.
- Test one behavior or coherent data-flow scenario at a time. An integration
  test can exercise multiple collaborating functions; several assertions about
  its result are fine.
- Parameterize a short list of genuinely equivalent cases. Avoid combinatorial
  matrices, boolean switches with branching assertions, and opaque case builders.
- Reuse existing helpers. Keep new helpers local until multiple tests need them;
  do not build a new test framework, base class, or generic factory.
- Comment on a non-obvious reason, not on what the next line already says.

## Use real, small inputs

For jobs pipelines, read the checked-in root-level `fixtures/`:

| Stage under test | Input | Expected output |
|---|---|---|
| Preparation | `fixtures/modules/` | `fixtures/tmp/` |
| Ingestion | `fixtures/tmp/` | `fixtures/raw/` |
| Exposed transformation | `fixtures/raw/` | `fixtures/exposed/` |
| Reports | `fixtures/exposed/` | Explicit expected report values; no separate report fixtures currently exist |

- Use `fixtures_root` for source paths and `read_fixture` for Parquet inputs and
  expected outputs. Do not hardcode an absolute checkout path.
- Do not regenerate fixtures during tests, call the data generator for each
  test, or assemble hundreds of fixed-width characters inline.
- For a malformed-input case, copy or read a valid fixture and change only the
  relevant field. Use `replace_declaration_fields` for fixed-width records.
- Write changed inputs and all job outputs under `tmp_path`, never into
  `fixtures/`. Preserve source padding, line order, column types, and nulls.
- If a behavior needs new representative data, add a small fixture and a
  reviewed expected result. Do not overwrite golden outputs just to pass a test.
- For simple non-pipeline functions in other packages, literals or small
  in-memory inputs are appropriate. Do not require file fixtures unnecessarily.

## Exercise real processing in integration tests

- Reuse the local `spark` fixture. Do not start and stop Spark in each test.
- Read actual input files, execute real parsing, validation, joins, and
  aggregation, and write the actual output into `tmp_path`. Read it back and
  compare its schema and complete contents with the expected fixture.
- Call the real stage entry point where possible. Do not recreate its pipeline
  in test code or mock intermediate transformations and validations.
- Replace only unavailable external boundaries with narrow local-file adapters
  or mocks: catalog writes, remote table reads, or storage-backed validation
  results. A replaced writer should preferably persist the real dataframe to a
  temporary Parquet file so the assertion can inspect the written output.
- When a boundary must be captured rather than persisted, compare the complete
  real dataframe passed to it, not just its row count or whether it was called.
  This is narrower coverage than testing the resulting file.
- Keep clocks deterministic where necessary.
- Assert call arguments when routing, namespace, or write mode is the contract;
  avoid coupling tests to incidental internal call sequences.
- File-driven integration tests must run without Docker, S3, databases,
  credentials, or a remote Spark server. Real local Spark and filesystem
  operations are expected; writes belong in temporary directories.

For a pure business-logic unit test, use the isolation rules above instead:
mock every collaborator and assert the business result without real I/O.

## Compare meaningful results

- For Spark integration results, use `assert_frames_equal(actual, expected)`
  from the jobs test fixtures. It checks column names and types plus all rows,
  including duplicate counts, without depending on physical row order.
- The helper ignores nullability because Parquet reads relax it. If nullability
  itself is the behavior being tested, assert it explicitly.
- Ignore column order only when the function does not promise it. Never discard
  meaningful fields or cast away type differences merely to pass a comparison.
- Use stored expected Parquet outputs for pipeline happy paths. For a small
  derived case, use explicit expected values or a simple independent calculation.
  Never call the function under test to generate its own expected result.
- Freeze runtime-generated timestamps using timezone-aware UTC values. The
  exposed fixture uses `2026-12-24 00:00:00` UTC; do not drop the timestamp column
  or use sleeps to make the test pass.
- For failures, use `pytest.raises` with the expected exception and a useful
  message match. Check that rejected rows are absent and valid rows are retained.
- Do not add exception swallowing, environment-dependent skips, or dependency
  changes to conceal a failing test.

## File-driven integration example

Keep a transformation integration test this direct:

```python
from datetime import UTC, datetime
from unittest.mock import patch

from jobs.consolidation.plugins.operaciones_titular import (
    build_operaciones_titular_dataframe,
)
from pyspark.sql import functions as F


def test_builds_expected_operation_holder_risk(
    spark, read_fixture, assert_frames_equal, tmp_path
):
    operations = read_fixture("raw/di001.parquet")
    direct_risk = read_fixture("raw/di002.parquet")
    indirect_risk = read_fixture("raw/di003.parquet")
    expected = read_fixture("exposed/operaciones_titular.parquet")

    with patch(
        "jobs.consolidation.plugins.operaciones_titular.F.current_timestamp",
        return_value=F.lit(datetime(2026, 12, 24, tzinfo=UTC)),
    ):
        actual = build_operaciones_titular_dataframe(
            operations, direct_risk, indirect_risk
        )

    output = str(tmp_path / "operaciones_titular.parquet")
    actual.write.parquet(output)

    assert_frames_equal(spark.read.parquet(output), expected)
```

Do not copy this as an additional duplicate test; follow its structure for the
new behavior.

## Verify the change

Run the affected test file first, then the package suite. For jobs:

```bash
uv run --package jobs pytest packages/jobs/tests/test_operaciones_titular.py -q
uv run --package jobs pytest packages/jobs/tests -q
uv run ruff check packages/jobs/tests
uv run ruff format --check packages/jobs/tests
git diff --check
```

Replace the example test path and package for the code being changed. Review the
diff for unrelated edits, fixture modifications, and weakened assertions. Report
what was tested and the actual results; do not claim an unrun suite passed.
