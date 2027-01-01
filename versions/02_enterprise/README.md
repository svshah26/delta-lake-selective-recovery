# Delta selective recovery research bundle — consolidated candidate

## Quick start on research-host

Extract into a **new** directory (the original project is intentionally not changed). Activate the existing tested virtual environment, then execute:

```bash
source ~/PycharmProjects/delta-selective-recovery/.venv/bin/activate
bash run_all_experiments.sh
```

Default **standard** profile: 56 expected unit tests (44 existing + 12 new), five isolated real validation scripts, 27 synthetic comparison cases (three sizes, three methods, three trials). It may take hours depending on local resources. Start with `bash run_all_experiments.sh quick` for one 10k-row-per-table trial, or `validation-only` for no benchmarks. `large` adds 10 million rows per table. The optional `BENCH_SIZES=50000000 BENCH_TRIALS=3` override is a stress-run, not validated capacity; monitor disk/storage and use only after smaller runs succeed. For 100 million rows per table, qualify capacity separately. All benchmark sizes are **per table**, with four tables.

The runner deliberately uses the activated venv's PySpark JVM jars, local[4] execution, a 6 GiB Java driver (override DRIVER_MEMORY), and temporary synthetic tables. It captures per-stage logs and stops on failed stages. Each run gets a new directory under `runs/`; source data and the supplied older evidence under `results/phase1_safety/` are preserved. Each benchmark case checkpoints raw results before proceeding. Failed runs are retained, not silently skipped. No automatic continuation from a failed checkpoint is implemented; rerun in a new directory, or use the logs to diagnose.

## Safety and scope

* Bounded CDF discovery and bounded matching current-row collection. The bound is on row counts, not bytes or scan costs.
* Explicit missing/duplicate current-key protection and post-mutation validation.
* Added deployment policy and version fence in the **causal_recover** API. Supply `deployment_profile=DeploymentProfile("externally_quiesced")` only when external writer isolation really has been established; synthetic test cases declare `isolated_synthetic`. Unknown isolation and unsupported atomic mode abstain. Catalog/runtime observations are recorded, but the framework does not verify a lock or detect support for a real atomic cross-table commit.
* The fence checks the declared table-version/commit-metadata vector before discovery/execution and before/after each action. It requires one commit per mutating action and catches unexpected declared-scope commits. It is not an atomic compare-and-set, cannot detect writes outside the declared scope, and cannot eliminate the time-of-check/time-of-use window. Do not use with active writers.
* Root merge checks the expected current values and assigns only columns found in the recovery plan. Rule code and validators are trusted, case-specific functions; neither their write scope nor semantic correctness can be inferred from metadata alone.
* A detected failure after a mutation is attempted returns PARTIAL_OR_UNKNOWN. No automatic rollback or global transaction is claimed. The associated legacy recover() API is not the subject of this benchmark and does not implement these same deployment/fencing controls; do not use it for production concurrent multi-table recovery.
* Source lineage covers the declared incident scope and depends on complete, accurate supplied metadata, not automatic lineage reconstruction. Deployment ids in incident metadata are contextual; root confirmation remains explicit.

## Benchmark protocol

Four deterministic synthetic Delta tables with equal numbers of rows, one dependent chain, 10 faulty keys by default, and one independent legitimate post-root note update. Each method is initialized in a fresh synthetic namespace with the same incident and seed per trial. Method order is randomized within a trial. Native restore rolls all four tables to their recorded pre-fault versions and intentionally loses the independent update; it is a recovery-speed reference **not correctness-equivalent**. Full rebuild has clean synthetic source plus the legitimate update available, rebuilds all rows, then recomputes all downstream tables. Selective recovery goes through the real framework API, structured history, CDF recovery, semantic validators and the commit fence.

Timing includes each method's planning/execution but excludes setup and the same final whole-table oracle; selective method includes its internal validation/fence overhead. Per-trial setup, recovery and oracle timings are recorded separately. The whole-table oracle compares deterministic values, row cardinality, distinct IDs, and preservation of the legitimate update. No speedup is asserted before execution. All measurements are single-node local Spark, not a distributed production cluster. Three trials provide descriptive variation only; add trials and workload shapes before generalizing. Summary provides median, min/max and sample SD; no significance claims.

## Generated evidence

`runs/<run>/status.txt`, `environment.txt`, `logs/`, `completed_stages.tsv`, `results/phase1_safety/`, `experiment_outputs/`, and `benchmark/{trials.json,trials.csv,summary.json,summary.csv,design.json,recovery_median.svg}`. The SVG is a simple chart of observed median recoveries and explicitly flags the native baseline's lack of correctness equivalence. Do not cite supplied historical timings as new benchmark measurements.

## Before publication

Actual server execution and review of every report are necessary. Additional fault types, different topology/dependency width, workload selectivity and larger scales, deployment capability experiments on actual alternative catalog configurations, and independent comparison against relevant research are recommended. The framework is a research prototype, not a production disaster recovery product.
