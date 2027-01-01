# Reproduction guide

## Tested environment

Ubuntu/Linux VM, 24 logical CPUs (Intel Xeon X5690), 39 GiB RAM; Python 3.12.3, Java 17, Spark/PySpark 4.1.1, Delta Spark 4.3.1. The measured workloads use local[4] Spark and generally a 6 GiB Java driver. See each evidence environment file for the actual run. Provision sufficient free disk (the scripts typically enforce at least 25 GiB, but large multi-run suites may require substantially more). No production tables, credentials or existing scheduler state should be used.

From the package root:
```bash
ROOT="$PWD"
python3.12 -m venv "$HOME/delta-artifact-venv"
source "$HOME/delta-artifact-venv/bin/activate"
python -m pip install -r "$ROOT/versions/07_plan_bound_taxi/requirements.txt"
export DELTA_PYTHON="$(command -v python)"
export PYTHON="$DELTA_PYTHON"
export TAXI_PARQUET="$HOME/data/yellow_tripdata_2024-01.parquet"
```
These requirements preserve the recorded Spark/Delta versions; pytest and PyYAML are range-pinned in the original files. Network access to Maven Central/PyPI may be necessary. Use a separate environment for historical Airflow. Each command below is independent; return to the root via `cd "$ROOT"`. Running every phase may take hours; the archived results can be inspected immediately without rerunning.

## Public input

NYC TLC Trip Record Data: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

Download January 2024 **Yellow Taxi** parquet from the official page. The endpoint used by the original runner was:
```bash
mkdir -p "$(dirname "$TAXI_PARQUET")"
curl --fail --location --retry 3 -o "$TAXI_PARQUET" \
  https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
echo "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510  $TAXI_PARQUET" | sha256sum -c -
```
Expected size: 49,961,641 bytes. If the hash differs, stop and document the dataset version rather than claiming an exact replication. The original records are projected, filtered and sorted; the first 100,001 projected observations supply 100,000 initial rows and one late row. Business transformation logic and injected faults are constructed research scenarios.

## Match each experiment to its source and evidence

| Experiment | Source version | Evidence directory | Command in source directory |
|---|---|---|---|
| Four-table standard & safety | 01_consolidated | 01_standard | `bash run_all_experiments.sh standard` |
| Four-table 10m rows/table only | 01_consolidated | 02_large | `BENCH_SIZES=10000000 bash run_all_experiments.sh large` |
| Six-table factorial, pilots | 02_enterprise | 03_enterprise | `bash run_enterprise_experiments.sh standard` |
| Safety & paired graph profiling | 03_advanced | 04_advanced | `bash run_advanced_experiments.sh standard` |
| Embedded Derby + Airflow 2.10.5 | 04_embedded_airflow | 05_embedded_airflow | `bash run_final_validation.sh` |
| External PostgreSQL Hive + Airflow 2.8.1 | 05_external_hive | 06_external_hive | `bash run_external_deployment.sh` (setup below) |
| Two additional external runs | 05_external_hive | 07_external_hive_repeats | `bash run_delta_external_repetitions.sh "$PWD"` |
| Synthetic plan-bound callbacks | 06_plan_bound_synthetic | 08_plan_bound_synthetic | `bash run_plan_driven_validation.sh` |
| Taxi plan-bound callbacks | 07_plan_bound_taxi | 09_plan_bound_taxi | `bash run_taxi_plan_validation.sh` |

For the final plan-driven suite:
```bash
cd "$ROOT/versions/07_plan_bound_taxi"
bash run_taxi_plan_validation.sh
```
The runner creates three isolated local Spark sessions with seeds 20270111–20270113, 100 noncontiguous fault IDs each, and archives the evidence. It checks the input SHA-256, 78 tests (plus 7 subtests in the original transcript), exact key scopes, all-table oracle agreement, and commit footprints. Runtime may vary with hardware/software/cache state.

### External metastore (optional, requires infrastructure)

The original external deployment used a separate PostgreSQL-backed Hive metastore and Airflow 2.8.1 with SequentialExecutor; Spark remained local. For reproduction, independently provision a **disposable research metastore** with compatible Hive schema, PostgreSQL JDBC driver (original 42.7.10), valid private hive-site.xml and a separate Airflow 2.8.1 installation. Do not copy your existing production config into this artifact. Set:
```bash
export AIRFLOW_BIN=/absolute/path/to/airflow-2.8.1/bin/airflow
export HIVE_SITE_XML=/absolute/private/path/hive-site.xml
export DELTA_HIVE_HOST=your-research-metastore-host
export DELTA_HIVE_PORT=5432
export DELTA_HIVE_DATABASE=your_research_metastore_db
cd "$ROOT/versions/05_external_hive"
bash run_external_deployment.sh
bash run_delta_external_repetitions.sh "$PWD"
```
The private configuration must point to the same host, port and database; place the compatible JDBC driver in the venv Spark classpath. Do not include secrets in release artifacts. The runner creates fresh Airflow SQLite state and uniquely named Hive namespaces but retains experiment data. Review resource use and clean up only research namespaces you own. These setup substitutions were syntax-checked, not rerun against another metastore.

## Manuscript evidence map

- Sections V–VI A: standard/large four-table and six-table enterprise per-trial tables. `oracle_match` and `expected_outcome` differ intentionally for native restore; compare both correctness and timing.
- VI B: `04_advanced/safety` and `04_advanced/profiling`; five expected safety outcomes and 24 profiling runs.
- VI C: embedded and external scheduler summaries and per-task evidence; only the latter were actual scheduler-process runs with remote PostgreSQL catalog.
- VI D: synthetic plan-bound four scenarios, including incomplete-lineage abstention without mutation.
- VI E: the three taxi plan-bound scenarios; no Airflow or external catalog in these runs. Same source and fixed deployment, varying fault IDs; not an apples-to-apples timing comparison against the scheduler experiments.

Legacy per-version readmes describe original circumstances and local paths. Use this guide for portable setup. Earlier historical logs, backup files, databases, and raw input were intentionally excluded; source versions and evidence are separate. See provenance for modifications. The code requires accurate supplied lineage and trusted callback rules, and does not support arbitrary concurrent multi-table transactions.
