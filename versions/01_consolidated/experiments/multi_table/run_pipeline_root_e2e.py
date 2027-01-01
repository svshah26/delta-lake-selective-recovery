"""
Controlled non-deployment-root experiment.

Goal:
Prove that the same confirmed-root / causal recovery architecture works when
the faulty root is a pipeline event rather than a deployment.

This experiment creates isolated pf_* Delta tables so it does not overwrite
the previously validated e2e_* evidence.
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable

from src.spark_session import create_spark_session
from src.discovery.table_discovery import discover_tables, describe_table
from src.discovery.fault_scope import find_fault_candidates, discover_impact_scope
from src.decision_engine.engine import CausalState, Decision, DecisionEngine
from src.lineage.metadata import parse_user_metadata

DB = "delta_recovery_research"

TABLES = {
    "members": "pf_members",
    "orders": "pf_orders",
    "payments": "pf_payments",
    "summary": "pf_account_summary",
}
SHADOWS = {
    "members": "pf_recovered_members",
    "orders": "pf_recovered_orders",
    "payments": "pf_recovered_payments",
    "summary": "pf_recovered_account_summary",
}

RESULT_DIR = Path("results/pipeline_root_e2e")
MANIFEST = Path("manifests/pipeline_root_e2e_manifest.json")


def fq(short):
    return f"{DB}.{TABLES[short]}"


def metadata(**items):
    return ";".join(f"{k}={v}" for k, v in items.items())


def set_meta(spark, value):
    spark.conf.set("spark.databricks.delta.commitInfo.userMetadata", value)


def clear_meta(spark):
    try:
        spark.conf.unset("spark.databricks.delta.commitInfo.userMetadata")
    except Exception:
        pass


def current_value(spark, table, column):
    return spark.table(table).select(column).first()[column]


def version(spark, table):
    return int(DeltaTable.forName(spark, table).history(1).select("version").first()["version"])


def create_baseline(spark):
    for t in list(TABLES.values()) + list(SHADOWS.values()):
        spark.sql(f"DROP TABLE IF EXISTS {DB}.{t}")

    spark.sql(f"""
      CREATE TABLE {fq('members')} (
        member_id BIGINT, member_name STRING, account_status STRING
      ) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed=true)
    """)
    spark.sql(f"""
      CREATE TABLE {fq('orders')} (
        order_id BIGINT, member_id BIGINT, order_amount DECIMAL(10,2), order_status STRING
      ) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed=true)
    """)
    spark.sql(f"""
      CREATE TABLE {fq('payments')} (
        payment_id BIGINT, order_id BIGINT, payment_amount DECIMAL(10,2), payment_status STRING
      ) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed=true)
    """)
    spark.sql(f"""
      CREATE TABLE {fq('summary')} (
        summary_id BIGINT, member_id BIGINT, total_paid DECIMAL(10,2), summary_status STRING
      ) USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed=true)
    """)

    rows = [
        ("members", "pf_members:1002", "INSERT INTO {} VALUES (1002,'Member_B','ACTIVE')"),
        ("orders", "pf_orders:5001", "INSERT INTO {} VALUES (5001,1002,200.00,'OPEN')"),
        ("payments", "pf_payments:7001", "INSERT INTO {} VALUES (7001,5001,200.00,'SETTLED')"),
        ("summary", "pf_account_summary:9001", "INSERT INTO {} VALUES (9001,1002,200.00,'CURRENT')"),
    ]
    for short, write_set, sql in rows:
        set_meta(spark, metadata(
            event_id=f"PF_BASELINE_{short.upper()}",
            actor="system",
            phase="known_good",
            lineage_status="complete",
            write_set=write_set,
        ))
        spark.sql(sql.format(fq(short)))
    clear_meta(spark)

    return {k: version(spark, fq(k)) for k in TABLES}


def apply_pipeline_incident(spark):
    # Root fault: a pipeline writes an invalid member state.
    m = metadata(
        event_id="PF_PIPELINE_001",
        actor="pipeline",
        phase="faulty_pipeline",
        lineage_status="complete",
        read_set="pf_members:1002",
        write_set="pf_members:1002",
        rule="faulty_pipeline_member_status",
    )
    set_meta(spark, m)
    spark.sql(f"UPDATE {fq('members')} SET account_status='PIPELINE_ERROR' WHERE member_id=1002")

    member = current_value(spark, fq("members"), "account_status")
    order = "READY" if member == "ACTIVE" else "HOLD"
    set_meta(spark, metadata(
        event_id="PF_EVT_001", actor="business", phase="post_fault",
        lineage_status="complete", read_set="pf_members:1002",
        write_set="pf_orders:5001", rule="order_status_from_member",
    ))
    spark.sql(f"UPDATE {fq('orders')} SET order_status='{order}' WHERE order_id=5001")

    order_now = current_value(spark, fq("orders"), "order_status")
    payment = "CLEARED" if order_now == "READY" else "BLOCKED"
    set_meta(spark, metadata(
        event_id="PF_EVT_002", actor="business", phase="post_fault",
        lineage_status="complete", read_set="pf_orders:5001",
        write_set="pf_payments:7001", rule="payment_status_from_order",
    ))
    spark.sql(f"UPDATE {fq('payments')} SET payment_status='{payment}' WHERE payment_id=7001")

    payment_now = current_value(spark, fq("payments"), "payment_status")
    summary = "HEALTHY" if member == "ACTIVE" and payment_now == "CLEARED" else "ATTENTION_REQUIRED"
    set_meta(spark, metadata(
        event_id="PF_EVT_003", actor="business", phase="post_fault",
        lineage_status="complete",
        read_set="pf_members:1002,pf_payments:7001",
        write_set="pf_account_summary:9001",
        rule="summary_status_from_member_and_payment",
    ))
    spark.sql(f"UPDATE {fq('summary')} SET summary_status='{summary}' WHERE summary_id=9001")
    clear_meta(spark)

    root_row = (
        DeltaTable.forName(spark, fq("members")).history()
        .select("version", "timestamp", "userMetadata")
        .collect()
    )
    root_row = [r for r in root_row if r["userMetadata"] and "event_id=PF_PIPELINE_001" in r["userMetadata"]][0]
    return root_row["timestamp"]


def app_tables(spark):
    out = []
    for item in discover_tables(spark, DB):
        name = item["table_name"]
        if not name.startswith("pf_") or "recovered" in name:
            continue
        try:
            if str(describe_table(spark, DB, name).get("format", "")).lower() == "delta":
                out.append(name)
        except Exception:
            pass
    return sorted(out)


def classify(scope):
    evidence = [
        x for x in scope.causal_events
        if x.event.event_id and (
            x.event.event_id == scope.root.event_id
            or bool(set(x.event.write_set) & scope.impacted_entities)
        )
    ]

    # Controlled chain ordering is derived from causal readiness.
    root = [x for x in evidence if x.event.event_id == scope.root.event_id][0]
    ordered = [root]
    remaining = [x for x in evidence if x is not root]
    available = set(root.event.write_set)

    while remaining:
        ready = [
            x for x in remaining
            if (set(x.event.read_set) & scope.impacted_entities) <= available
        ]
        if not ready:
            ordered.extend(remaining)
            break
        ready.sort(key=lambda x: (x.timestamp, x.table_name, x.version))
        x = ready[0]
        ordered.append(x)
        available.update(x.event.write_set)
        remaining.remove(x)

    engine = DecisionEngine()
    state = CausalState(set(), set())
    decisions = []
    for x in ordered:
        d = engine.classify(
            x.event, state,
            confirmed_root_event_id=scope.root.event_id,
        )
        decisions.append((x, d))
    return decisions


def recover(spark, baseline, decisions):
    for short, shadow in SHADOWS.items():
        spark.sql(f"DROP TABLE IF EXISTS {DB}.{shadow}")
        df = spark.sql(f"SELECT * FROM {fq(short)} VERSION AS OF {baseline[short]}")
        (df.write.format("delta").mode("overwrite")
           .option("overwriteSchema", "true")
           .saveAsTable(f"{DB}.{shadow}"))

    for evidence, decision in decisions:
        if decision == Decision.EXCLUDE:
            continue
        if decision == Decision.ABSTAIN:
            raise AssertionError(f"Unexpected ABSTAIN: {evidence.event.event_id}")
        if decision == Decision.SAFE_REPLAY:
            raise AssertionError(f"Unexpected SAFE_REPLAY in this controlled causal chain: {evidence.event.event_id}")
        rule = evidence.event.rule

        if rule == "order_status_from_member":
            member = current_value(spark, f"{DB}.{SHADOWS['members']}", "account_status")
            value = "READY" if member == "ACTIVE" else "HOLD"
            spark.sql(f"UPDATE {DB}.{SHADOWS['orders']} SET order_status='{value}' WHERE order_id=5001")
        elif rule == "payment_status_from_order":
            order = current_value(spark, f"{DB}.{SHADOWS['orders']}", "order_status")
            value = "CLEARED" if order == "READY" else "BLOCKED"
            spark.sql(f"UPDATE {DB}.{SHADOWS['payments']} SET payment_status='{value}' WHERE payment_id=7001")
        elif rule == "summary_status_from_member_and_payment":
            member = current_value(spark, f"{DB}.{SHADOWS['members']}", "account_status")
            payment = current_value(spark, f"{DB}.{SHADOWS['payments']}", "payment_status")
            value = "HEALTHY" if member == "ACTIVE" and payment == "CLEARED" else "ATTENTION_REQUIRED"
            spark.sql(f"UPDATE {DB}.{SHADOWS['summary']} SET summary_status='{value}' WHERE summary_id=9001")
        else:
            raise KeyError(f"Unregistered recomputation rule: {rule}")


def recovered_state(spark):
    return {
        "member_status": current_value(spark, f"{DB}.{SHADOWS['members']}", "account_status"),
        "order_status": current_value(spark, f"{DB}.{SHADOWS['orders']}", "order_status"),
        "payment_status": current_value(spark, f"{DB}.{SHADOWS['payments']}", "payment_status"),
        "summary_status": current_value(spark, f"{DB}.{SHADOWS['summary']}", "summary_status"),
    }


def oracle():
    member = "ACTIVE"
    order = "READY" if member == "ACTIVE" else "HOLD"
    payment = "CLEARED" if order == "READY" else "BLOCKED"
    summary = "HEALTHY" if member == "ACTIVE" and payment == "CLEARED" else "ATTENTION_REQUIRED"
    return {
        "member_status": member,
        "order_status": order,
        "payment_status": payment,
        "summary_status": summary,
    }


def main():
    spark = create_spark_session("PipelineRootFaultExperiment")
    spark.sparkContext.setLogLevel("WARN")
    try:
        print("\\n========== PIPELINE-ROOT TWO-INPUT RECOVERY ==========")
        baseline = create_baseline(spark)
        root_time = apply_pipeline_incident(spark)

        # These are the ONLY operator-style inputs used by discovery.
        starting_table = "pf_members"
        suspected_time = root_time

        print("Operator input #1 :", starting_table)
        print("Operator input #2 :", suspected_time)

        candidates = find_fault_candidates(
            spark, DB, starting_table, suspected_time, 30
        )
        if not candidates:
            raise AssertionError("No candidate commits found.")

        print("\\nCandidate commits:")
        for i, c in enumerate(candidates, 1):
            print(
                f"  [{i}] {c.event_id} table={c.table_name} version={c.version} "
                f"time={c.timestamp} actor={c.actor} distance={c.distance_seconds:.3f}s"
            )

        root = candidates[0]
        assert root.event_id == "PF_PIPELINE_001", f"Unexpected root candidate: {root.event_id}"
        assert root.actor == "pipeline", f"Root actor must be pipeline, got {root.actor}"

        print("\\nControlled root confirmation :", root.event_id)
        print("Root actor                   :", root.actor)
        print("Root actor drives EXCLUDE?   : NO")

        tables = app_tables(spark)
        scope = discover_impact_scope(spark, DB, root, tables)

        print("\\nAutomatically discovered impacted tables:")
        for t in sorted(scope.impacted_tables):
            print("  -", t)

        expected_tables = {
            "pf_members", "pf_orders", "pf_payments", "pf_account_summary"
        }
        scope_match = set(scope.impacted_tables) == expected_tables

        decisions = classify(scope)
        print("\\nRecovery decisions:")
        for e, d in decisions:
            print(f"  {e.event.event_id:16} -> {d.value}")

        actual_decisions = {e.event.event_id: d.value for e, d in decisions}
        expected_decisions = {
            "PF_PIPELINE_001": "EXCLUDE",
            "PF_EVT_001": "RECOMPUTE",
            "PF_EVT_002": "RECOMPUTE",
            "PF_EVT_003": "RECOMPUTE",
        }
        decision_match = actual_decisions == expected_decisions

        recover(spark, baseline, decisions)
        recovered = recovered_state(spark)
        expected = oracle()
        exact = recovered == expected
        fault_eliminated = all(
            v not in {"PIPELINE_ERROR", "HOLD", "BLOCKED", "ATTENTION_REQUIRED"}
            for v in recovered.values()
        )

        print("\\nRecovered state :", recovered)
        print("Oracle state    :", expected)
        print("Impact-scope match      :", "PASS" if scope_match else "FAIL")
        print("Decision match          :", "PASS" if decision_match else "FAIL")
        print("Exact oracle match      :", "PASS" if exact else "FAIL")
        print("Fault values eliminated :", "PASS" if fault_eliminated else "FAIL")

        RESULT_DIR.mkdir(parents=True, exist_ok=True)
        result = {
            "experiment": "pipeline_root_two_input_recovery",
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "operator_inputs": {
                "starting_table": starting_table,
                "suspected_time": str(suspected_time),
            },
            "confirmed_root_event_id": root.event_id,
            "confirmed_root_actor": root.actor,
            "root_actor_used_as_exclusion_condition": False,
            "automatically_impacted_tables": sorted(scope.impacted_tables),
            "decisions": [
                {
                    "event_id": e.event.event_id,
                    "actor": e.event.actor,
                    "decision": d.value,
                    "read_set": sorted(e.event.read_set),
                    "write_set": sorted(e.event.write_set),
                    "rule": e.event.rule,
                }
                for e, d in decisions
            ],
            "recovered_state": recovered,
            "independent_oracle": expected,
            "impact_scope_match": scope_match,
            "decision_match": decision_match,
            "exact_oracle_match": exact,
            "fault_values_eliminated": fault_eliminated,
        }
        result_path = RESULT_DIR / "result.json"
        result_path.write_text(json.dumps(result, indent=2, default=str))

        MANIFEST.parent.mkdir(parents=True, exist_ok=True)
        MANIFEST.write_text(json.dumps({
            "experiment": result["experiment"],
            "source_tables": TABLES,
            "recovery_tables": SHADOWS,
            "baseline_versions": baseline,
            "root_event": root.event_id,
            "root_actor": root.actor,
            "oracle_method": "independent deterministic business-rule evaluation",
            "purpose": "test fault-origin-neutral confirmed-root architecture with pipeline root",
        }, indent=2, default=str))

        ok = scope_match and decision_match and exact and fault_eliminated
        print("Evidence file           :", result_path)
        print("Manifest                :", MANIFEST)
        print("\\n==================================================")
        print(" PIPELINE-ROOT RECOVERY RESULT :", "PASS" if ok else "FAIL")
        print("==================================================")
        if not ok:
            raise SystemExit(1)
    finally:
        clear_meta(spark)
        spark.stop()


if __name__ == "__main__":
    main()
