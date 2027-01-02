import json
import os
import traceback
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from experiments.validation import run_plan_bound_experiment as benchmark

WORK = Path(os.environ["WORK"])

# Change workload size in memory only.
benchmark.N = 1_000_000

print("Implementation:", benchmark.__file__)
print("Rows per table:", benchmark.N)
print("Tables:", benchmark.TABLES)
print("Total rows per trial:", benchmark.N * len(benchmark.TABLES))

builder = (
    SparkSession.builder
    .master("local[4]")
    .appName("RC4MillionRowValidation")
    .config("spark.driver.memory", "6g")
    .config("spark.sql.catalogImplementation", "in-memory")
    .config("spark.sql.warehouse.dir", str(WORK / "warehouse"))
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.ui.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
)

sp = configure_spark_with_delta_pip(builder).getOrCreate()

sp.sparkContext.setLogLevel("ERROR")

results = []

try:
    assert sp.version == "4.1.1"

    for seed, count, incomplete in (
        (20270102, 100, False),
        (20270104, 100, True),
    ):
        print("=" * 70, flush=True)

        print(
            "RUNNING:",
            seed,
            "FAULTS:", count,
            "INCOMPLETE LINEAGE:", incomplete,
            flush=True
        )

        try:
            record = benchmark.scenario(
                sp, seed, count, incomplete
            )

        except Exception:
            record = {
                "seed": seed,
                "incomplete_lineage": incomplete,
                "result": "ERROR",
                "error": traceback.format_exc(),
            }

        results.append(record)

        (WORK / "results.json").write_text(
            json.dumps(results, indent=2, default=str)
        )

        print(
            "SCENARIO RESULT:",
            record["result"],
            record.get("checks", record.get("error")),
            flush=True
        )

finally:
    sp.stop()

summary = []

for r in results:
    expected = (
        "ABSTAIN"
        if r["incomplete_lineage"]
        else "PASS"
    )

    actual = r.get(
        "recovery_result", {}
    ).get("status", "ERROR")

    summary.append({
        "seed": r["seed"],
        "expected_framework_status": expected,
        "actual_framework_status": actual,
        "rows_per_table": r.get("rows_per_table"),
        "seconds": r.get("seconds"),
        "validation_result": r["result"],
        "checks": r.get("checks", {}),
        "error": r.get("error"),
    })

overall = (
    len(summary) == 2
    and all(
        r["validation_result"] == "PASS"
        and r["expected_framework_status"]
            == r["actual_framework_status"]
        for r in summary
    )
)

report = {
    "overall": "PASS" if overall else "FAIL",
    "scenarios": summary,
}

(WORK / "summary.json").write_text(
    json.dumps(report, indent=2)
)

print("=" * 70)
print(json.dumps(report, indent=2))
print("Evidence directory:", WORK)

raise SystemExit(0 if overall else 1)
