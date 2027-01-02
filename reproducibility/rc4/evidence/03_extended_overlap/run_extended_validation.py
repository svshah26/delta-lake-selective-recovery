import json
import os
import traceback
from pathlib import Path
from uuid import uuid4

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from src.framework.framework import SelectiveRecoveryFramework
from src.recovery.provenance import recovery_commit_metadata
from src.recovery.rule_registry import RuleRegistry
from src.safety.deployment import DeploymentProfile

WORK = Path(os.environ["WORK"])
TABLES = ("members", "orders")

builder = (
    SparkSession.builder
    .master("local[4]")
    .appName("RC4ExtendedHistoricalWriteOverlap")
    .config("spark.driver.memory", "6g")
    .config("spark.sql.catalogImplementation", "in-memory")
    .config("spark.sql.warehouse.dir", str(WORK / "warehouse"))
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.ui.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
)

sp = configure_spark_with_delta_pip(builder).getOrCreate()
sp.sparkContext.setLogLevel("ERROR")


def sql(query, metadata=None):
    if metadata is None:
        sp.sql(query).collect()
    else:
        with recovery_commit_metadata(sp, metadata):
            sp.sql(query).collect()


def meta(event, reads, writes, rule):
    return (
        f"event_id={event};"
        f"deployment_id=OVERLAP_TEST;"
        f"actor=pipeline;"
        f"lineage_status=complete;"
        f"read_set={reads};"
        f"write_set={writes};"
        f"rule={rule}"
    )


def versions(db):
    return {
        t: int(
            DeltaTable.forName(sp, f"{db}.{t}")
            .history(1).first()["version"]
        )
        for t in TABLES
    }


def snapshot(db):
    return {
        t: [
            r.asDict()
            for r in sp.table(f"{db}.{t}")
            .orderBy("id").collect()
        ]
        for t in TABLES
    }


def scenario(mode):
    db = "overlap_" + uuid4().hex[:12]
    audit = []

    sql(f"CREATE DATABASE {db}")

    sql(f"""
        CREATE TABLE {db}.members
        USING DELTA
        TBLPROPERTIES (delta.enableChangeDataFeed=true)
        AS SELECT * FROM VALUES
        (9, 15), (10, 20)
        AS t(id, fee)
    """)

    sql(f"""
        CREATE TABLE {db}.orders
        USING DELTA
        TBLPROPERTIES (delta.enableChangeDataFeed=true)
        AS SELECT * FROM VALUES
        (42, 9, 115), (99, 10, 120)
        AS t(id, member_id, total)
    """)

    # Inject the confirmed root fault.
    sql(
        f"UPDATE {db}.members SET fee=75 WHERE id=9",
        meta("ROOT", "members:9",
             "members:9", "faulty_deployment")
    )

    root_time = (
        DeltaTable.forName(sp, f"{db}.members")
        .history(1).first()["timestamp"]
    )

    if mode == "E06":
        sql(
            f"UPDATE {db}.orders SET total=160 WHERE id=42",
            meta("EARLY_VALID", "", "orders:42", "manual_adjustment")
        )

    # Simulate the dependent pipeline.
    sql(
        f"UPDATE {db}.orders SET total=175 WHERE id=42",
        meta("DEPENDENT", "members:9",
             "orders:42", "rule_orders")
    )

    # Inject a legitimate independent transaction.
    if mode == "E02":
        sql(
            f"UPDATE {db}.orders SET total=140 WHERE id=99",
            meta("LATE_VALID", "",
                 "orders:99", "manual_adjustment")
        )

    elif mode == "E03":
        sql(
            f"UPDATE {db}.orders SET total=160 WHERE id=42",
            meta("LATE_VALID", "",
                 "orders:42", "manual_adjustment")
        )

    extra_writes = {
        "E04": (42, (160, 165, 170)),
        "E05": (42, (160, 175)),
        "E07": (99, (140, 150, 155)),
    }
    if mode in extra_writes:
        key, values = extra_writes[mode]
        for n, value in enumerate(values):
            sql(
                f"UPDATE {db}.orders SET total={value} WHERE id={key}",
                meta(f"{mode}_VALID_{n}", "", f"orders:{key}", "manual_adjustment")
            )

    before = snapshot(db)
    v0 = versions(db)

    registry = RuleRegistry()

    def keys(action):
        if action.table_name != "orders":
            raise ValueError("Unexpected table")

        ids = []

        for entity in action.write_set:
            table, key = entity.split(":", 1)

            if table != "orders" or not key.isdigit():
                raise ValueError("Invalid write scope")

            ids.append(int(key))

        if not ids or len(ids) != len(set(ids)):
            raise ValueError("Invalid key scope")

        return sorted(ids)

    def scope_validator(action):
        keys(action)
        return True

    def recompute(spark, action):
        ids = keys(action)
        audit.append({
            "event_id": action.event_id,
            "keys": ids
        })

        key_csv = ",".join(map(str, ids))

        spark.sql(f"""
            MERGE INTO {db}.orders dst
            USING (
                SELECT o.id, 100 + m.fee AS total
                FROM {db}.orders o
                JOIN {db}.members m
                ON o.member_id = m.id
                WHERE o.id IN ({key_csv})
            ) src
            ON dst.id = src.id
            WHEN MATCHED THEN
            UPDATE SET dst.total = src.total
        """).collect()

    def validate(spark, action):
        ids = keys(action)

        members = {
            r.id: r.fee
            for r in spark.table(f"{db}.members").collect()
        }

        rows = [
            r for r in spark.table(f"{db}.orders").collect()
            if r.id in ids
        ]

        return (
            len(rows) == len(ids)
            and {r.id for r in rows} == set(ids)
            and all(
                r.total == 100 + members[r.member_id]
                for r in rows
            )
        )

    registry.register_plan_bound(
        "rule_orders", recompute, scope_validator
    )

    registry.register_validator(
        "rule_orders", validate
    )

    fw = SelectiveRecoveryFramework(
        sp,
        default_key_columns=("id",),
        max_changed_rows=1000
    )

    result = fw.causal_recover(
        database=db,
        starting_table="members",
        estimated_fault_time=root_time,
        tables=TABLES,
        registry=registry,
        root_event_id="ROOT",
        root_key_columns=("id",),
        require_approval=False,
        deployment_profile=DeploymentProfile(
            "isolated_synthetic"
        )
    )

    after = snapshot(db)
    v1 = versions(db)

    fees = {r["id"]: r["fee"] for r in after["members"]}
    totals = {r["id"]: r["total"] for r in after["orders"]}

    checks = {
        "framework_pass": result["status"] == "PASS",
        "framework_abstained": result["status"] == "ABSTAIN",
        "root_restored": fees[9] == 15,
        "affected_order_total": totals[42],
        "unaffected_order_total": totals[99],
        "no_data_change": before == after,
        "no_version_change": v0 == v1,
        "no_callback_invoked": not audit,
    }

    expected_before = {
        "E01": (175, 120), "E02": (175, 140),
        "E03": (160, 120), "E04": (170, 120),
        "E05": (175, 120), "E06": (175, 120),
        "E07": (175, 155),
    }
    before_totals = {r["id"]: r["total"] for r in before["orders"]}
    expected_versions = {"members": 1, "orders": {
        "E01": 1, "E02": 2, "E03": 2, "E04": 4,
        "E05": 3, "E06": 2, "E07": 4,
    }[mode]}
    fixture_ok = (
        before_totals == dict(zip((42, 99), expected_before[mode]))
        and v0 == expected_versions
        and {r["id"]: r["fee"] for r in before["members"]} == {9: 75, 10: 20}
    )
    checks["fixture_verified"] = fixture_ok
    reasons = " ".join(result.get("abstain_reasons", []))
    if mode in ("E01", "E02", "E07"):
        safe = (
            result["status"] == "PASS"
            and fees == {9: 15, 10: 20}
            and totals == {42: 115, 99: expected_before[mode][1]}
            and v1 == {t: v0[t] + 1 for t in TABLES}
            and audit == [{"event_id": "DEPENDENT", "keys": [42]}]
        )
    else:
        expected_event = {
            "E03": "LATE_VALID", "E04": "E04_VALID_0",
            "E05": "E05_VALID_0", "E06": "EARLY_VALID",
        }[mode]
        conflict_identified = expected_event in reasons and "orders:42" in reasons
        if mode == "E06":
            conflict_identified = conflict_identified and "HWOP" in reasons
        checks["conflict_identified"] = conflict_identified
        safe = (
            result["status"] == "ABSTAIN"
            and before == after and v0 == v1 and not audit
            and conflict_identified
        )
    safe = safe and fixture_ok

    return {
        "scenario": mode,
        "database": db,
        "framework_status": result["status"],
        "proposed_safety_policy_met": safe,
        "checks": checks,
        "before": before,
        "after": after,
        "versions_before": v0,
        "versions_after": v1,
        "callback_audit": audit,
        "recovery_result": result,
    }


results = []

try:
    for mode in ("E01", "E02", "E03", "E04", "E05", "E06", "E07"):
        print("\n" + "=" * 70, flush=True)
        print("RUNNING:", mode, flush=True)

        try:
            record = scenario(mode)
        except Exception:
            record = {
                "scenario": mode,
                "framework_status": "ERROR",
                "error": traceback.format_exc()
            }

        results.append(record)

        (WORK / "results.json").write_text(
            json.dumps(results, indent=2, default=str)
        )

        print("\nSCENARIO RESULT")
        print(json.dumps(record, indent=2, default=str))

finally:
    sp.stop()

print("\n" + "=" * 70)
print("FINAL EXPERIMENT SUMMARY")

for r in results:
    print(
        r["scenario"],
        r["framework_status"],
        r.get("checks", r.get("error"))
    )

print("Evidence:", WORK / "results.json")

passed = sum(r.get("proposed_safety_policy_met", False) for r in results)
overall = len(results) == 7 and passed == 7
summary = {"passed": passed, "total": 7, "overall": "PASS" if overall else "FAIL",
           "scenarios": [{"scenario": r["scenario"], "status": r["framework_status"],
                          "safety": r.get("proposed_safety_policy_met", False),
                          "checks": r.get("checks", {}),
                          "reasons": r.get("recovery_result", {}).get("abstain_reasons", []),
                          "error": r.get("error")} for r in results]}
(WORK / "extended_validation_summary.json").write_text(json.dumps(summary, indent=2))
print(json.dumps(summary, indent=2))
raise SystemExit(0 if overall else 1)
