# Phase 4 — advanced enterprise validation

This isolated package copies the validated enterprise baseline, with **no changes to src/**.
It adds an experimental compact event-hyperedge graph and scoped profiling. The reference
and compact variants both execute the same recovery engine, trust checks, CDF, version
fence, validation and full six-table oracle. No performance improvement is assumed.

## Run on the Ubuntu VM

```bash
cd ~
tar -xzf delta_research_advanced_validation.tar.gz
cd ~/delta_research_advanced_validation
source ~/PycharmProjects/delta-selective-recovery/.venv/bin/activate
bash run_advanced_experiments.sh
```

The standard runner expects 64 unit tests, 5 safety scenarios, and 24 paired profile
trials (100K and 1M members × 10 and 500 roots × 3 repetitions × 2 graph variants).
Use `bash run_advanced_experiments.sh quick` for 5 safety and 2 profile trials instead.
There is no need to rerun the old 100 enterprise trials. Each run has a unique evidence
directory. It stops on the first unexpected result, preserving the trial and logs.
All databases are freshly named synthetic namespaces in a temporary local warehouse.
Never point this at production data. A free-space gate defaults to 25 GiB.

### Safety cases
- Complete metadata, multiple legitimate independent note updates, one late order
  line, and corresponding unaffected branch/summary recomputation. Full independent
  formula checks include the late line and both note updates.
- Missing logical commit metadata: abstain without writes.
- Later same-cell changed and returned: abstain with historical conflict evidence.
- Deterministic interleaving by a second Spark session after plan approval, before
  the first recovery action: refuse the stale plan; preserve the external commit.
- Injected failed payment validator: explicit partial/unknown status, no summary commit.

### Profiling
Stage timings are inclusive and nested, not additive. Recovery wall time excludes
setup and the shared final oracle. A matched pair shares the incident seed and
scope and uses a seeded permutation of the two variants. Each trial has a fresh
namespace; the Spark process is shared within a stage. Compact graph visitation
indexes events by read entity, visits each event once, and returns the same
conservative all-to-all reachability as the reference. It is an experimental
representation, not a more precise lineage algorithm. It is only activated within
the profiler, never installed as the production graph. The output includes raw
commit metrics, exact action set, oracle checks, stage medians, and SVG timing chart.

### Evidence archive

```bash
cd ~/delta_research_advanced_validation
RUN="$(find "$PWD/runs" -mindepth 1 -maxdepth 1 -type d -name '*_advanced_*' | sort | tail -1)"
test -n "$RUN" && tar --exclude='warehouse_*' --exclude='embedded_metastore' \
    -czf ~/delta_advanced_results.tar.gz -C "$RUN" .
ls -lh ~/delta_advanced_results.tar.gz
```

### Optional Airflow
A manual DAG is provided in airflow_dags. No Airflow installation is attempted.
On an existing Airflow deployment with BashOperator available, set
DELTA_ADVANCED_ROOT to the absolute project directory and DELTA_ADVANCED_PYTHON to
the existing Delta venv's absolute python path in the scheduler/worker environment.
Place the DAG into your configured DAG folder, then manually trigger
delta_advanced_validation. Its task runs the quick suite, using the separate Delta
venv, and must complete successfully to claim real Airflow execution.
Do not claim Airflow integration validation merely from the DAG file.
No scheduler setup, Databricks, Foundry, or simultaneous multi-writer validation
is included. The interleaving test isn't a distributed lock test; multi-table
recovery is sequential and non-atomic. A larger/deeper dependency topology and
an independent real-world data workload remain potential future experiments.

### Local verification
Pure-Python model and graph tests are independently runnable without Spark.
The VM must execute the actual Spark safety and paired profiling experiments.
