"""Reproducible synthetic four-table benchmark; no production tables are used."""
import argparse
import csv
import json
import random
import shutil
import statistics
import sys
import traceback
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4
from xml.sax.saxutils import escape

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from src.framework.framework import SelectiveRecoveryFramework
from src.recovery.rule_registry import RuleRegistry
from src.recovery.provenance import recovery_commit_metadata
from src.safety.deployment import DeploymentProfile

METHODS = ["native_restore", "full_rebuild", "selective"]
TABLES = ["members", "orders", "payments", "summary"]
FIELDS = ["n_per_table", "total_rows", "fault_rows", "trial", "seed",
          "execution_order", "method", "recovery_seconds", "framework_status",
          "incorrect_rows", "legitimate_update_preserved", "oracle_match",
          "expected_outcome", "setup_seconds", "validation_seconds"]


def run(spark, sql, metadata=None):
    with recovery_commit_metadata(spark, metadata):
        return spark.sql(sql).collect()


def md(event, actor, read, write, rule):
    return (f"event_id={event};deployment_id=BENCH_001;actor={actor};"
            f"lineage_status=complete;read_set={read};write_set={write};rule={rule}")


def entity(name, lo, hi):
    return ",".join(f"{name}:{i}" for i in range(lo, hi))


def setup(spark, db, n, lo, hi):
    spark.sql(f"CREATE DATABASE {db}")
    m, o, p, s = [f"{db}.{t}" for t in TABLES]
    run(spark, f"""CREATE TABLE {m} USING DELTA
        TBLPROPERTIES(delta.enableChangeDataFeed=true)
        AS SELECT id, CAST(id % 100 + 100 AS BIGINT) AS value, 'BASE' AS note
        FROM range({n})""")
    for name, source, expression in [
        (o, m, "value * 2"), (p, o, "value + 5"), (s, p, "value * 3")
    ]:
        run(spark, f"""CREATE TABLE {name} USING DELTA
            TBLPROPERTIES(delta.enableChangeDataFeed=true)
            AS SELECT id, CAST({expression} AS BIGINT) AS value FROM {source}""")
    initial = {t: int(DeltaTable.forName(spark, f"{db}.{t}").history(1).first()["version"])
               for t in TABLES}
    members = entity("members", lo, hi)
    run(spark, f"UPDATE {m} SET value=value+50 WHERE id >= {lo} AND id < {hi}",
        md("ROOT", "pipeline", members, members, "fault"))
    history = DeltaTable.forName(spark, m).history(1).first()
    run(spark, f"UPDATE {m} SET note='LEGIT' WHERE id={n-1}",
        md("LEGIT", "business", f"members:{n-1}", f"members:{n-1}", "legitimate_note"))

    def merge(sp, target, source, expr):
        sp.sql(f"""MERGE INTO {target} t USING
            (SELECT id, CAST({expr} AS BIGINT) AS value FROM {source}
             WHERE id >= {lo} AND id < {hi}) x
            ON t.id=x.id WHEN MATCHED THEN UPDATE SET t.value=x.value""").collect()

    registry = RuleRegistry()
    for i, (table, target, source_table, source, expr, oracle) in enumerate([
        ("orders", o, "members", m, "value * 2", "(id % 100 + 100) * 2"),
        ("payments", p, "orders", o, "value + 5", "(id % 100 + 100) * 2 + 5"),
        ("summary", s, "payments", p, "value * 3", "((id % 100 + 100) * 2 + 5) * 3"),
    ], 1):
        rule = f"rule_{table}"
        def recompute(sp, target=target, source=source, expr=expr):
            merge(sp, target, source, expr)
        def validate(sp, action, target=target, oracle=oracle):
            row = sp.sql(f"""SELECT count(*) AS n,
                count(DISTINCT id) AS distinct_n,
                count_if(NOT (value <=> ({oracle}))) AS bad
                FROM {target} WHERE id >= {lo} AND id < {hi}""").first()
            return row["n"] == hi-lo and row["distinct_n"] == hi-lo and row["bad"] == 0
        with recovery_commit_metadata(spark, md(
            f"DEP_{i}", "application", entity(source_table, lo, hi),
            entity(table, lo, hi), rule
        )):
            recompute(spark)
        registry.register(rule, recompute)
        registry.register_validator(rule, validate)
    return initial, history["timestamp"], registry


def oracle(spark, db, n):
    expressions = {
        "members": "id % 100 + 100",
        "orders": "(id % 100 + 100) * 2",
        "payments": "(id % 100 + 100) * 2 + 5",
        "summary": "((id % 100 + 100) * 2 + 5) * 3",
    }
    details = {}
    for t in TABLES:
        expression = expressions[t]
        note = f" OR NOT (note <=> CASE WHEN id={n-1} THEN 'LEGIT' ELSE 'BASE' END)" if t == "members" else ""
        row = spark.sql(f"""SELECT count(*) AS n, count(DISTINCT id) AS distinct_n,
            count_if(id IS NULL OR id < 0 OR id >= {n}
              OR NOT (value <=> ({expression})){note}) AS bad
            FROM {db}.{t}""").first()
        details[t] = row.asDict()
    legit = spark.sql(f"SELECT count(*) FROM {db}.members WHERE id={n-1} AND note='LEGIT'").first()[0] == 1
    # For this workload ids must cover [0,n) exactly; report value/row mismatch separately.
    cardinality_ok = all(d["n"] == n and d["distinct_n"] == n for d in details.values())
    bad = sum(d["bad"] for d in details.values())
    return bad, legit, cardinality_ok and bad == 0, cardinality_ok, details


def execute(spark, db, n, k, method, initial, root_time, registry):
    names = [f"{db}.{t}" for t in TABLES]
    m, o, p, s = names
    start = perf_counter()
    report = {}
    if method == "native_restore":
        for t, name in zip(TABLES, names):
            DeltaTable.forName(spark, name).restoreToVersion(initial[t]).collect()
        status = "COMPLETED"
    elif method == "full_rebuild":
        # Clean input and legitimate update are known for the synthetic workload.
        # Rebuild every row, then materialize every downstream table.
        run(spark, f"""INSERT OVERWRITE TABLE {m}
            SELECT id, CAST(id % 100 + 100 AS BIGINT),
            CASE WHEN id={n-1} THEN 'LEGIT' ELSE 'BASE' END FROM range({n})""")
        for target, source, expr in [
            (o, m, "value * 2"), (p, o, "value + 5"), (s, p, "value * 3")
        ]:
            run(spark, f"INSERT OVERWRITE TABLE {target} SELECT id, CAST({expr} AS BIGINT) FROM {source}")
        status = "COMPLETED"
    else:
        report = SelectiveRecoveryFramework(spark, max_changed_rows=k).causal_recover(
            database=db, starting_table="members", estimated_fault_time=root_time,
            tables=TABLES, registry=registry, root_event_id="ROOT",
            root_key_columns=("id",), require_approval=False,
            deployment_profile=DeploymentProfile("isolated_synthetic"),
        )
        status = report["status"]
    return perf_counter()-start, status, report


def write_results(out, records):
    out.mkdir(parents=True, exist_ok=True)
    (out/"trials.json").write_text(json.dumps(records, indent=2, default=str))
    with (out/"trials.csv").open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(records)
    summary = []
    for n in sorted({r["n_per_table"] for r in records}):
        for method in METHODS:
            rows = [r for r in records if r["n_per_table"] == n and r["method"] == method]
            if not rows:
                continue
            times = [r["recovery_seconds"] for r in rows if isinstance(r.get("recovery_seconds"), (int, float)) and r.get("expected_outcome")]
            summary.append({
                "n_per_table": n, "method": method, "trials": len(rows),
                "expected_outcomes": sum(bool(r.get("expected_outcome")) for r in rows),
                "oracle_matches": sum(bool(r.get("oracle_match")) for r in rows),
                "median_seconds": statistics.median(times) if times else None,
                "min_seconds": min(times) if times else None, "max_seconds": max(times) if times else None,
                "sample_stdev_seconds": statistics.stdev(times) if len(times)>1 else None,
            })
    (out/"summary.json").write_text(json.dumps(summary, indent=2))
    if summary:
        with (out/"summary.csv").open("w", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(summary[0]))
            writer.writeheader()
            writer.writerows(summary)
    # Honest chart: native restore is not correctness-equivalent to the other methods.
    rows = [r for r in summary if r["median_seconds"] is not None]
    width, height = 1000, max(150, 100 + 34*len(rows))
    maximum = max([r["median_seconds"] for r in rows] or [1]) or 1
    colors = {"native_restore":"#64748b","full_rebuild":"#d97706","selective":"#087f5b"}
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        '<g font-family="Arial" fill="#172033">',
        '<text x="20" y="28" font-size="20" font-weight="bold">Median recovery wall time (seconds)</text>',
        '<text x="20" y="52" font-size="13">Native restore intentionally loses the legitimate update; compare correctness separately.</text>']
    for i,r in enumerate(rows):
        y=78+34*i
        label=f'{r["n_per_table"]:,}/table | {r["method"]} | oracle {r["oracle_matches"]}/{r["trials"]}'
        value=r["median_seconds"]
        bar=500*value/maximum
        parts += [f'<text x="20" y="{y+14}" font-size="12">{escape(label)}</text>',
                  f'<rect x="365" y="{y}" width="{bar:.2f}" height="19" fill="{colors[r["method"]]}"/>',
                  f'<text x="{375+bar:.2f}" y="{y+14}" font-size="12">{value:.3f}</text>']
    parts += ['</g></svg>']
    (out/"recovery_median.svg").write_text("\n".join(parts))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", default="10000,100000,1000000")
    ap.add_argument("--trials", type=int, default=3)
    ap.add_argument("--fault-rows", type=int, default=10)
    ap.add_argument("--seed", type=int, default=20270101)
    ap.add_argument("--min-free-gib", type=int, default=25)
    ap.add_argument("--out", default="benchmark")
    args = ap.parse_args()
    sizes = [int(x) for x in args.sizes.split(",")]
    if args.trials < 1 or args.fault_rows < 1 or any(n <= args.fault_rows or n > 100_000_000 for n in sizes):
        ap.error("Invalid sizes, repetitions or fault count")
    if args.fault_rows > 500:
        ap.error("Fault counts above 500 require a separately qualified metadata/plan design")
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    records = []
    with TemporaryDirectory(prefix="delta_benchmark_", dir=str(out.resolve())) as tmp:
        spark = configure_spark_with_delta_pip(
            SparkSession.builder.appName("DeltaRecoveryBenchmark").master("local[4]")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.warehouse.dir", Path(tmp).as_uri())
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
        ).getOrCreate()
        try:
            spark.sparkContext.setLogLevel("WARN")
            (out/"design.json").write_text(json.dumps({
                **vars(args), "spark_version": spark.version, "master": spark.sparkContext.master,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "rows_per_table": sizes, "table_count": 4,
                "warm_session": True, "method_order": "seeded randomized within each trial",
                "timing": "recovery only; setup and full oracle separate",
                "baseline_note": "native restore loses legitimate update; full rebuild has clean synthetic input and prior legitimate update",
            }, indent=2))
            for n in sizes:
                for trial in range(1, args.trials+1):
                    seed = args.seed + n + trial
                    rng = random.Random(seed)
                    lo = rng.randrange(0, n-args.fault_rows)
                    hi = lo+args.fault_rows
                    methods = list(METHODS)
                    rng.shuffle(methods)
                    for order, method in enumerate(methods, 1):
                        if shutil.disk_usage(tmp).free < args.min_free_gib * 1024**3:
                            raise RuntimeError("Free-space safety gate reached")
                        db = "bench_" + uuid4().hex[:12]
                        r = dict(n_per_table=n,total_rows=4*n,fault_rows=args.fault_rows,trial=trial,
                                 seed=seed,execution_order=order,method=method,fault_start=lo)
                        print(f"BENCH n={n} trial={trial} method={method}", flush=True)
                        try:
                            start = perf_counter()
                            initial, root_time, registry = setup(spark,db,n,lo,hi)
                            r["setup_seconds"] = perf_counter()-start
                            elapsed,status,detail=execute(spark,db,n,args.fault_rows,method,initial,root_time,registry)
                            r.update(recovery_seconds=elapsed, framework_status=status, framework_report=detail)
                            start=perf_counter()
                            bad,legit,match,cardinality,details=oracle(spark,db,n)
                            r.update(validation_seconds=perf_counter()-start, incorrect_rows=bad,
                                     legitimate_update_preserved=legit,oracle_match=match,
                                     cardinality_ok=cardinality,oracle_details=details)
                            r["expected_outcome"] = (status=="COMPLETED" and cardinality and bad==1 and not legit
                                if method=="native_restore" else
                                status in {"PASS","COMPLETED"} and match and legit)
                        except Exception as exc:
                            r.update(expected_outcome=False,error=str(exc),traceback=traceback.format_exc())
                        finally:
                            records.append(r)
                            write_results(out, records)
                            spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE").collect()
                            spark.catalog.clearCache()
                        if not r["expected_outcome"]:
                            raise RuntimeError(f"Unexpected benchmark outcome: {r}")
        finally:
            spark.stop()
    print(f"Benchmark completed: {len(records)} measured trials; results: {out}")

if __name__ == "__main__":
    main()
