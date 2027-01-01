# Phase 5 final research validation

This standalone project preserves all 56 source files from Phase 4 unchanged.
No production data or existing metastore is used.

## Run

```bash
cd ~
tar -xzf delta_research_final_validation.tar.gz
cd ~/delta_research_final_validation
source ~/PycharmProjects/delta-selective-recovery/.venv/bin/activate
bash run_final_validation.sh
```

The runner checks the original Spark 4.1.1 / Delta 4.3.1 environment, runs 69
regression/model tests, installs pinned Airflow 2.10.5 in its own Python 3.12
virtual environment (only if not already installed), and downloads NYC TLC
January 2024 yellow taxi parquet from the official TLC-linked endpoint.
Network access to PyPI, GitHub constraints, and TLC CDN is required if packages
or input are not cached. If the taxi download is blocked, supply a local
single yellow taxi parquet file, for example:
`TAXI_PARQUET=/absolute/path/yellow_tripdata_2024-01.parquet bash run_final_validation.sh`.
The runner records its SHA-256, and local file provenance must be checked
before using the result as evidence. Neither an Airflow server nor external
services are started; the pinned release is for reproducibility in an isolated
local experiment, not a recommendation for a new production deployment.

Official data: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
Airflow constraints installation: https://airflow.apache.org/docs/apache-airflow/2.10.5/start/index.html

## Design

Standard: 100,000 initial trip rows plus one staged late record; 100 root faults.
Two fresh 15-task DAG runs, reference then experimental parallel snapshot.
Quick: 10,000 initial rows, 10 faults, one reference DAG run only.
Override with TAXI_ROWS and FAULT_ROWS; allowed bounds are 1–500 faults,
rows >= faults + 103 and <= 1,000,000. The source is filtered to non-null
projected trip fields and reasonably bounded nonnegative values; first N+1
sorted projected observations are used, not a random or representative sample.
Identical projected rows are indistinguishable but not discarded. Research IDs
are assigned sequentially. Actual TLC fare, tip, distance, time, and location
fields are preserved in the immutable seed; money converted to integer cents.
Derived transformations and all injected faults/business events are hypothetical.

One DAG has the following six data-producing tasks:
ingest → fare_calc and tip_calc → reconciliation → quality → report.
A faulty root update and two independent valid note updates precede a second
propagation pass with separate Airflow task instances. The final late input is
read from a separately staged parquet file; it is inserted into the root and
each derived table with metadata before recovery. There is no claim of
six distinct production DAGs or of scheduler-load performance.

Before recovery an independent oracle verifies exact expected corrupt data
and exactly k missing/unexpected clean rows per table. The framework discovers
root changes from CDF, uses full supplied event lineage, and recomputes five
derived tables through registered rules with validators. Final EXCEPT ALL
checks from the immutable seed enforce equality of all six tables, including
the two legitimate changes and the late row. Each recovery table must gain
exactly one commit; exact planned key scope and full results are recorded.
The DAG uses real Airflow BashOperator tasks via dags test, with a persistent
isolated Hive/Derby catalog and separate Spark JVM per task. The SQLite task
instance database is checked for every actual task state. DAG concurrency is
one so that Derby can be used safely; sequential local execution is not
distributed production validation.

Snapshot candidate: every checkpoint still reads each table and exact metadata
through the original snapshot function; a bounded pool of three threads reads
tables concurrently. Any read failure propagates. There is no atomic snapshot
or lock guarantee. This is an experimental variant only; original source
unchanged. Reference and parallel are one descriptive pair, not statistically
powered, and fixed run order may introduce warm-cache effects. No speedup is
assumed. Existing Phase 3 and 4 results remain the main comparative benchmark.

Outputs: status.txt, source_manifest.json, environment, logs, dependency
versions, per-task evidence, actual Airflow task states, root metadata,
recovery report and raw commit metrics, independent oracle and summary.
Failures stop and preserve evidence. Every temporary database is scoped to the
new run. Data is retained locally for debugging; the evidence archive excludes
raw seed/table data and metastore/SQLite/config. No existing run is deleted.

```bash
bash package_final_results.sh
```

Windows:
`scp researcher@research-host:/home/researcher/delta_final_results.tar.gz "$env:USERPROFILE\Downloads"`

Offline verification: 13 pure Python tests passed across the original workload
model, compact graph, and new model. The task-state validator passed synthetic
success/failure fixtures. Python compilation and shell syntax passed. Spark
and Airflow are unavailable in the authoring environment, so actual DAG import,
execution, persistence, and recovery require VM validation.
