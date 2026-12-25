# Apache DataFusion Comet benchmark

This page records a local comparison of the Module I validation workload with
baseline Spark and Apache DataFusion Comet. The benchmark notebook is
[`notebooks/comet_benchmark.ipynb`](../notebooks/comet_benchmark.ipynb).

## Results

The default `module-level.csv` (13 rules) was run through `run_formulas()`. Each
measured run reads the source Iceberg data, evaluates the rules, and waits for
the overwrite of the Parquet dataset at
`s3a://<ICEBERG_CATALOG_BUCKET>/staging/temp/<YYYYMMDD>/validaciones_modulos.parquet`
to complete.
Each run produced 79 holder/fproceso result rows.

| Spark mode | Run 1 | Run 2 | Run 3 | Mean |
|---|---:|---:|---:|---:|
| Baseline | 22.781 s | 21.770 s | 21.530 s | 22.027 s |
| Comet 1.2.0 | 13.815 s | 14.958 s | 14.355 s | 14.376 s |

Comet reduced the mean runtime by **34.7%** (7.651 s), or about **1.53×**
faster, in this run. Timings are wall-clock duration of `run_formulas()` and
exclude session startup. One full run per mode was used as an unreported
warm-up before the three measured runs. Both modes used Spark 4.1.1 / Scala
2.13.17, `local[6]`, a 4 GiB driver heap, and 1 GiB off-heap memory; the
baseline also had off-heap enabled so the resource settings matched.

## Configuration and reproduction

Comet was enabled with:

```text
spark.plugins=org.apache.spark.CometPlugin
spark.comet.enabled=true
spark.comet.exec.enabled=true
spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager
spark.memory.offHeap.enabled=true
spark.memory.offHeap.size=1g
```

The Spark image includes Comet, but it is disabled by default. These settings
are benchmark-only; the optimization under test is Comet's native query
execution and shuffle manager. Off-heap memory is held constant between modes
rather than counted as a Comet-specific gain.

To repeat the comparison, use the notebook and the temporary Compose override
described in [Docker and S3 setup](docker-setup.md). Recreate the Spark service
between modes; the notebook detects the connected mode and keeps both
summaries available in the same kernel. The benchmark did not require changing
`.env`.

These measurements are specific to the local dataset and Docker environment;
data volume, object-store state, and host load affect the result.
