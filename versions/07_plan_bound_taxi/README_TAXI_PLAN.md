# Plan-bound NYC Taxi validation

Run the consolidated script on research-host. Uses Python 3.12 / Spark 4.1.1 /
Delta 4.3.1 from the existing research venv. No packages installed or production
data touched. The original source file is read-only and verified against the
SHA-256 from the earlier public-data validation. Default input:
`~/delta_research_final_validation/data/yellow_tripdata_2024-01.parquet`.
If stored elsewhere, set TAXI_PARQUET to the absolute path. 

```bash
bash run_taxi_plan_validation.sh
```

## Experimental design

Three independent seeded fault sets, each with 100 noncontiguous root keys selected
from 99,998 eligible row IDs. Each trial uses 100,000 projected public taxi records
and one legitimate late-arriving record in each of six Delta tables (600,006 total).
The original six-table transformations and projection are retained. Faults add
707 cents to fare, propagate through the five derived tables, then a late trip
and two valid note updates must be preserved. These are designed transformations
and faults on public data, not real taxi business incidents.

The injection harness uses known sampled keys. The recovery routine is passed
only Spark and a confirmed root timestamp, and registers plan-bound callbacks.
Each callback decodes the approved action scope and runs a restricted MERGE;
separate Python validators calculate expected values from current upstream
records. No injected ID array or retained seed is passed to recovery. The
independent seed-derived oracle is evaluated only by the harness, before and
after the recovery. The harness also records exact pre/postimage CDF keys,
one commit per table, output row counts, callback and validator scopes, late
record presence and note preservation. All three runs must pass.

## Isolation and limitations

Each trial starts a fresh Spark local[4] process and uses a dedicated warehouse
with in-memory catalog and empty Spark conf directory. No Airflow or remote Hive
metastore is used in this test: those were exercised in prior experiments.
No claim of distributed execution, multi-table atomicity or automatic lineage
capture is made. The three seeds vary incident scope; the dataset, cardinality
and deployment configuration are fixed. This is a within-configuration validation,
not a controlled latency comparison with the prior Airflow timings.

The runner returns a compact evidence archive in the home directory, even on
failure; warehouse and raw data are excluded. Provide the archive for analysis.
Local preparation: source and shell syntax checks and pure-Python tests; real
Spark/Delta execution must occur on the configured research server.
