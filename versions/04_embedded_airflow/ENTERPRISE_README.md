# Enterprise-style branching Delta recovery benchmark (follow-up bundle)

The previously validated core framework is unchanged. This bundle contains the original source, previous real evidence and tests, plus a separate enterprise-style experiment suite. It uses exclusively synthetic data. It is not a production or cloud deployment.

## Run

Extract into a new directory and activate the tested virtual environment:

    source ~/PycharmProjects/delta-selective-recovery/.venv/bin/activate
    bash run_enterprise_experiments.sh

- Standard: 56 existing regression tests + 6 model tests; five-case in-memory pilot; a factorial benchmark (100k and 1m members × 10, 100, 500 faulty members × five methods × three trials = 90 main cases); five-case Hive/Derby catalog pilot. Total 100 Spark cases. Runs may take hours.
- Quick: bash run_enterprise_experiments.sh quick — five in-memory and five Hive cases, 10k members, 10 faults, one repetition; no main benchmark.
- Large: includes 10m members (110m total rows) in main matrix; not recommended before standard evaluation and resource qualification.
- Environment overrides: ENT_SIZES=100000 ENT_FAULTS=10,100,500 ENT_TRIALS=3 etc. DRIVER_MEMORY=6g default, MIN_FREE_GIB=25 default. SKIP_HIVE=1 skips only the Hive pilot and records that choice; do not use it to claim both catalog settings were validated.

Stop on critical errors. Each case checkpoints JSON, CSV, summary and SVG in a unique run directory. No retry or resume is silently performed. Do not interpret a failed run as a completed experiment. Existing project directories and your prior run archives are untouched.

## Dataset and directed acyclic graph

Six real Delta tables:

| Table | Rows | Description |
|---|---:|---|
| members | N | id, score and note |
| order_lines | 4N | immutable order line facts |
| payment_lines | 3N | immutable payment line facts |
| order_totals | N | members JOIN order_lines, aggregate by member |
| payment_totals | N | members JOIN payment_lines, aggregate by member |
| summary | N | join order_totals and payment_totals |

Total 11N rows (1.1m or 11m at standard sizes). An injected root update alters score by +7 for a random contiguous interval of k members; the affected aggregates and summary are computed using the corrupted input. One independent legitimate update to note on the final member occurs after the fault and outside the interval. Exact logical read/write sets for affected entity keys are captured in Delta commit metadata. Fact tables are declared in the version-fenced scope but remain immutable. This is synthetic instrumentation, not automatically discovered lineage or arbitrary SQL inference.

Before timing, each case independently verifies fault propagation into all four mutable tables. For selective recovery, registry callbacks filter the actual joined and aggregated queries by affected member keys. Separate validators compare against closed-form expected values. The full final oracle checks every table for exact values, cardinality and distinct keys, including all immutable fact rows and the independent legitimate note. The SQL closed-form oracle was also checked against direct Python summation for 220 IDs, including fault boundaries.

## Five methods

1. Native restore of four mutated tables to their clean versions (negative correctness reference; loses legitimate update).
2. Native restore + explicit replay of the known legitimate note event (correctness-equivalent baseline under this workload).
3. Full rebuild using known clean synthetic member seed and replaying the independent update; rebuild all downstream rows using the same join and aggregation business rules.
4. Manually keyed repair using known faulty keys and clean score formula; targeted recomputation using the same scoped queries. Privileged baseline excludes fault discovery and causal planning.
5. Framework selective recovery with actual CDF, supplied structured lineage, registered recomputations, validators, version fencing and recovery provenance.

Native restore without replay is intentionally expected to produce exactly one wrong record. Every other method must match the whole-data oracle to pass. The method order is randomized deterministically within each trial; every method gets a fresh, equivalent synthetic namespace. Timings separate recovery, setup, whole-data validation and commit inspection; the framework's recovery time includes its safety checks. CSV contains recovery-plus-final-validation time too. The non-framework baselines do not have the same internal safety controls and have privileged information where stated. Compare efficiency honestly; no speedup is assumed.

Per-case operationMetrics maps are collected from real Delta history after the timing interval. They are operation-specific, not directly equivalent measurements of physical I/O across methods. The exact commit footprint and immutable table version checks are mandatory. The expected number of recovery commits is four for all methods except restore+replay (five). Actual incident scope must match precisely the four mutable tables and k keys in each. The ordinary rollback negative reference never counts as a full oracle match.

## Deployment scope

The default engine is local Spark 4.1.1 / Delta 4.3.1, local[4], 4 shuffle partitions, driver 6 GiB. A separate Hive/embedded Derby catalog pilot is designed to confirm runtime catalog selection, real table recovery under that catalog configuration, and negative gates for unknown writer isolation and unimplemented atomic multi-table mode. Both settings share the same local Spark engine. Neither is a Databricks, Airflow, Palantir or multi-node deployment; no claim of platform portability, actual isolation enforcement, or atomic multi-table transaction is warranted. Writer quiescence is an explicit precondition. The version fence is not a distributed lock.

## Evidence and limitations

runs/<run>/status.txt, completed_stages.tsv, environment.txt, logs/, experiment_outputs/, pilot/, enterprise/, hive/ (if enabled). Each stage output includes trials.json, trials.csv, summary.json, summary.csv, design.json, recovery_median.svg; Hive's isolated embedded metastore is not needed for result sharing. The prior measured standard and large case summaries are under results/prior_actual/. These are previous actual results, not new enterprise measurements.

Local build verification: six independent model tests and syntax checks passed; the original 56 unit tests and real tests were already verified on user hardware for the unchanged core. New Spark SQL and Hive catalog pilots have not been executed in the build environment. The automated pilot is a required gate. See results/enterprise_build_validation/model_tests.txt.

Given the prior 10m/table comparison (selective median 40.23 s; full rebuild 15.01 s; native rollback 27.72 s), the paper cannot currently claim an overall runtime advantage. The purpose of the new experiments is to evaluate realistic tradeoffs, not to manufacture a favorable result. Still synthetic and single-node, only one fixed fan-out/topology, three repetitions per condition; stronger external validation is needed for broader claims.
