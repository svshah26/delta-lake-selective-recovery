# RC4 Research Reproducibility Package

## Overview

RC4 extends the Delta Lake selective recovery framework
with Historical Write-Overlap Protection (HWOP).

The policy conservatively blocks recovery when independent
historical write targets overlap planned recovery mutations.

The purpose is to prevent silent loss of legitimate historical
transactions during selective multi-table recovery.

## Source versions

- RC3 baseline:
  0aa9ae9d3316d1256ba0b5a705b5b3a9a0cb66bb

- RC4 implementation:
  b90838dadc5e6e4e30082d2d814611157789073e

RC4 changes are limited to versions/07_plan_bound_taxi.
Earlier framework versions retain their historical status.

## Experimental environment

- Operating system: Ubuntu 24.04
- Python: 3.12.3
- Apache Spark: 4.1.1
- Delta Lake: 4.3.1
- Java: 17
- pytest: 9.1.1
- Hardware: Intel Xeon X5690
- Logical CPUs: 24
- Memory: approximately 39 GiB
- Spark execution: local[4]

Experiments used isolated local Delta Lake workspaces.

## Recorded results

| Experiment | Result |
|---|---|
| Regression tests | 89 passed, 7 subtests passed |
| RC3 overlap comparison | 2 of 3 safety outcomes |
| RC4 overlap comparison | 3 of 3 safety outcomes |
| Extended historical overlap | 7 of 7 expected outcomes |
| Synthetic four-table validation | 4 of 4 scenarios |
| NYC Taxi validation | 54 of 54 recorded checks |
| Planning benchmark | 100 measured operations |
| Million-row validation | 2 of 2 scenarios |
| Column-disjoint validation | 8 of 8 expected outcomes |

An expected ABSTAIN is a successful policy outcome,
not a successful data recovery.

## Reproduction environment

Activate an appropriate Python environment and install
the required dependencies.

    python -m pip install pyspark==4.1.1 delta-spark==4.3.1 pytest==9.1.1

Java 17 and access to the required Spark/Delta Maven
dependencies are needed.

From the repository root:

    export REPO="$PWD"
    export SRC="$REPO/versions/07_plan_bound_taxi"
    export EVIDENCE="$REPO/reproducibility/rc4/evidence"

    export SPARK_HOME="$(python -c 'import pyspark; from pathlib import Path; print(Path(pyspark.__file__).resolve().parent)')"

    export PATH="$SPARK_HOME/bin:$PATH"
    export SPARK_LOCAL_IP=127.0.0.1
    export PYSPARK_PYTHON="$(command -v python)"
    export PYSPARK_DRIVER_PYTHON="$(command -v python)"
    export PYTHONPATH="$SRC"

    export RUN="$(mktemp -d)"

Use a fresh experiment workspace for each invocation.
Do not overwrite the archived evidence.

## Regression tests

    cd "$SRC"
    python -m pytest tests/ -q --tb=short

## Extended historical overlap validation

    export WORK="$RUN/extended"
    mkdir -p "$WORK"
    cd "$WORK"

    python "$EVIDENCE/03_extended_overlap/run_extended_validation.py"

Expected:
E01 PASS, E02 PASS, E03 ABSTAIN,
E04 ABSTAIN, E05 ABSTAIN, E06 ABSTAIN, E07 PASS.

## Synthetic four-table validation

    mkdir -p "$RUN/synthetic"
    cd "$RUN/synthetic"

    python -m experiments.validation.run_plan_bound_experiment \
        --output "$RUN/synthetic/results.json" \
        --warehouse "$RUN/synthetic/warehouse"

The tracked workload uses 5,000 initial records per table.

## Million-row validation

    export WORK="$RUN/million"
    mkdir -p "$WORK"
    cd "$WORK"

    python "$EVIDENCE/07_million_rows/run_million_validation.py"

This experiment contains one recovery trial and one
incomplete-lineage abstention trial.

Each trial contains one million initial records per table
across four tables.

The successful recovery affects 400 logical record keys.
This is 0.01% of the four million logical records, not a
measurement of physical file I/O.

## NYC Taxi validation

Dataset:
NYC Taxi and Limousine Commission Yellow Taxi Trip Records,
January 2024.

Filename:
yellow_tripdata_2024-01.parquet

Expected SHA-256:

    c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510

The source dataset is not redistributed in this package.

Set DATASET to the locally downloaded Parquet file.

    export DATASET="/absolute/path/yellow_tripdata_2024-01.parquet"

    for SEED in 20270111 20270112 20270113; do
        mkdir -p "$RUN/taxi/$SEED"
        (
            cd "$RUN/taxi/$SEED"

            python -m experiments.final.run_taxi_plan_validation \
                --source "$DATASET" \
                --seed "$SEED" \
                --work "$RUN/taxi/$SEED/work" \
                --evidence "$RUN/taxi/$SEED/evidence"
        )
    done

Each recorded trial contains six tables with 100,001
records per table and 100 selected faulty record IDs.

## RC3 versus RC4 comparison

Create a separate RC3 checkout:

    git -C "$REPO" worktree add --detach "$RUN/rc3" \
        0aa9ae9d3316d1256ba0b5a705b5b3a9a0cb66bb

    export SRC3="$RUN/rc3/versions/07_plan_bound_taxi"

    for RELEASE in RC3 RC4; do
        if [ "$RELEASE" = RC3 ]; then
            IMPL="$SRC3"
        else
            IMPL="$SRC"
        fi

        export WORK="$RUN/overlap/$RELEASE"
        mkdir -p "$WORK"

        (
            cd "$WORK"

            PYTHONPATH="$IMPL" \
                python "$EVIDENCE/01_rc3_overlap/run_overlap_validation.py"
        )
    done

Expected RC3 E03 behavior:
Framework reports PASS but overwrites the independent
historical order value from 160 to 115.

Expected RC4 E03 behavior:
Framework reports ABSTAIN, preserves the value 160 and
performs no recovery mutations or callbacks.

Inspect results.json for the safety outcome. The comparison
runner's process exit status alone is not sufficient.

## Planning scalability benchmark

Using SRC3 from the comparison procedure:

    for RELEASE in RC3 RC4; do
        if [ "$RELEASE" = RC3 ]; then
            IMPL="$SRC3"
        else
            IMPL="$SRC"
        fi

        mkdir -p "$RUN/planning"

        PYTHONPATH="$IMPL" \
            python "$EVIDENCE/06_planning/benchmark_planning.py" \
                --release "$RELEASE" \
                --output "$RUN/planning/${RELEASE}.json"
    done

This benchmark measures in-memory execution-plan
validation, not complete Spark recovery planning.

Five repetitions are measured at each workload size
and overlap configuration for each release.

## Column-disjoint write validation

    for REPEAT in 1 2; do
        for RELEASE in RC3 RC4; do

            if [ "$RELEASE" = RC3 ]; then
                IMPL="$SRC3"
            else
                IMPL="$SRC"
            fi

            export WORK="$RUN/column/$REPEAT/$RELEASE"
            mkdir -p "$WORK"

            (
                cd "$WORK"

                RELEASE="$RELEASE" PYTHONPATH="$IMPL" \
                    python "$EVIDENCE/08_column_disjoint/run_column_validation.py"
            )
        done
    done

RC4 is deliberately conservative at entity-key granularity.
It may abstain when writes modify different columns of
the same record, even if preservation would be possible.

## Scope and limitations

- The recovery root must be explicitly confirmed.
- Safety depends on accurate, complete lineage and write sets.
- Trusted recomputation functions and validators are required.
- External writer isolation must be established.
- Atomic multi-table recovery is not guaranteed.
- SAFE_REPLAY preserves existing unaffected effects;
  it is not a general-purpose historical transaction replay.
- Entity-level overlap checking can reduce recovery availability.
- Preliminary causal preview readiness is not final execution
  approval. The validated execution plan controls execution.
- Planning latency is workload- and hardware-dependent.
- Earlier Airflow and Hive results are historical framework
  evidence, not newly executed RC4 deployment experiments.

## Artifact integrity

Run from the reproducibility/rc4 directory:

    sha256sum -c SHA256SUMS.txt

Archived results describe the original experiments.
New runs may produce different identifiers, timestamps
and execution durations.
