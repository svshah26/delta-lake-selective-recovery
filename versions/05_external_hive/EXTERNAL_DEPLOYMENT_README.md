# Final external catalog / actual scheduler experiment

Use only with authorization to create a new research namespace in the existing
PostgreSQL-backed Hive metastore. The operator has already verified that Spark
4.1.1 on research-host can use the configured external catalog.

```bash
cd ~
tar -xzf delta_research_external_deployment.tar.gz
cd ~/delta_research_external_deployment
bash run_external_deployment.sh
```

No packages are reinstalled. The installed /usr/local/bin/airflow (2.8.1) runs a
new scheduler with SequentialExecutor and fresh SQLite metadata in the unique
run directory. The existing airflow user's metadata DB and MAPO DAGs are not
used. The original Phase 5 DAG and Delta source are unchanged. The new task
variant uses a symlink to the existing hive-site.xml and verifies the expected
PostgreSQL JDBC endpoint and hive catalog before each processing step.
No credentials are copied into the bundle. A unique delta_research_* namespace
is created with an explicitly dedicated local warehouse location. Existing
namespaces are rejected; subsequent tasks check the persistent namespace and
its location. There is no DROP or schema migration against the existing Hive
metastore. This does create new metadata entries and research table data;
the namespace and data are retained for audit. The original source file is
read-only and the existing prior runs and source code are not modified.

The runner uses the previously downloaded TLC parquet in the Phase 5 project;
set TAXI_PARQUET to an alternate local file if needed and verify its provenance.
One 15-task run uses 100,000 initial observations, one late record, and 100
faulty root records; final equality across 600,006 rows is required. The
reference (sequential snapshots) is used so the experiment isolates the
deployment environment, not a new optimization. Local Spark still uses
local[4]. Data is on local storage; the external PostgreSQL is a metadata store,
not a remote compute or data cluster.

The runner reports actual scheduler-registered DAG and task states,
start/end times, independent final oracle, exact commit footprint and
per-task external catalog checks. If a task fails, the runner stops and
preserves the evidence. No webserver is started. Only the new scheduler is
stopped on exit; no existing Airflow processes are targeted.

```bash
bash package_external_results.sh
```

The results archive contains only structured evidence and environment metadata.
It excludes the hive-site.xml symlink, Airflow configuration/database, raw
Delta/Parquet files and unreviewed logs. For failures inspect the run's local
logs first and share a redacted error excerpt if required.

Offline validations: unchanged 56 src files, 13 pure Python model/graph checks,
shell and Python syntax, synthetic scheduler state success/failure fixtures.
Actual Airflow and Spark run must still be validated on the user's server.
