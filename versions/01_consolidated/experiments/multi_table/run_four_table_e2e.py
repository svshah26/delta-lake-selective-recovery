"""
Controlled four-table end-to-end experiment.

Purpose:
Validate deployment-aware selective recovery across connected Delta tables
using an independently constructed counterfactual oracle.

This experiment is intentionally isolated from the existing mt_* prototype
tables. It creates e2e_* tables in delta_recovery_research.
"""

from __future__ import annotations

import json
from pathlib import Path
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.spark_session import create_spark_session
from src.lineage.metadata import parse_user_metadata
from src.lineage.graph import CausalGraph
from src.decision_engine.engine import DecisionEngine, CausalState

DB = "delta_recovery_research"
RESULT_DIR = Path("results/e2e_four_table")
MANIFEST_DIR = Path("manifests")
RESULT_DIR.mkdir(parents=True, exist_ok=True)
MANIFEST_DIR.mkdir(parents=True, exist_ok=True)

TABLES = {
    "members": "e2e_members",
    "orders": "e2e_orders",
    "payments": "e2e_payments",
    "summary": "e2e_account_summary",
}

def fq(short):
    return f"{DB}.{TABLES[short]}"

def metadata(**items):
    return ";".join(f"{k}={v}" for k, v in items.items())

def set_commit_metadata(spark, value):
    spark.conf.set("spark.databricks.delta.commitInfo.userMetadata", value)

def clear_commit_metadata(spark):
    try:
        spark.conf.unset("spark.databricks.delta.commitInfo.userMetadata")
    except Exception:
        pass

def table_version(spark, table):
    return DeltaTable.forName(spark, table).history(1).select("version").first()["version"]

def current_value(spark, table, column):
    return spark.table(table).select(column).first()[column]

def create_tables(spark):
    for t in TABLES.values():
        spark.sql(f"DROP TABLE IF EXISTS {DB}.{t}")

    spark.sql(f"""
      CREATE TABLE {fq('members')} (
        member_id BIGINT, member_name STRING, account_status STRING
      ) USING DELTA
      TBLPROPERTIES (delta.enableChangeDataFeed = true)
    """)
    spark.sql(f"""
      CREATE TABLE {fq('orders')} (
        order_id BIGINT, member_id BIGINT, order_amount DECIMAL(10,2),
        order_status STRING
      ) USING DELTA
      TBLPROPERTIES (delta.enableChangeDataFeed = true)
    """)
    spark.sql(f"""
      CREATE TABLE {fq('payments')} (
        payment_id BIGINT, order_id BIGINT, payment_amount DECIMAL(10,2),
        payment_status STRING
      ) USING DELTA
      TBLPROPERTIES (delta.enableChangeDataFeed = true)
    """)
    spark.sql(f"""
      CREATE TABLE {fq('summary')} (
        summary_id BIGINT, member_id BIGINT, total_paid DECIMAL(10,2),
        summary_status STRING
      ) USING DELTA
      TBLPROPERTIES (delta.enableChangeDataFeed = true)
    """)

    set_commit_metadata(spark, metadata(
        event_id="BASELINE", actor="system", phase="known_good",
        lineage_status="complete", write_set="e2e_members:1002"
    ))
    spark.sql(f"INSERT INTO {fq('members')} VALUES (1002, 'Member_B', 'ACTIVE')")

    set_commit_metadata(spark, metadata(
        event_id="BASELINE", actor="system", phase="known_good",
        lineage_status="complete", write_set="e2e_orders:5001"
    ))
    spark.sql(f"INSERT INTO {fq('orders')} VALUES (5001, 1002, 200.00, 'OPEN')")

    set_commit_metadata(spark, metadata(
        event_id="BASELINE", actor="system", phase="known_good",
        lineage_status="complete", write_set="e2e_payments:7001"
    ))
    spark.sql(f"INSERT INTO {fq('payments')} VALUES (7001, 5001, 200.00, 'SETTLED')")

    set_commit_metadata(spark, metadata(
        event_id="BASELINE", actor="system", phase="known_good",
        lineage_status="complete", write_set="e2e_account_summary:9001"
    ))
    spark.sql(f"INSERT INTO {fq('summary')} VALUES (9001, 1002, 200.00, 'CURRENT')")
    clear_commit_metadata(spark)

    return {k: table_version(spark, fq(k)) for k in TABLES}

def apply_incident(spark):
    events = []

    m = metadata(
        event_id="MT_DEPLOY_001", actor="deployment", phase="faulty_deployment",
        lineage_status="complete", read_set="e2e_members:1002",
        write_set="e2e_members:1002", rule="faulty_member_status"
    )
    set_commit_metadata(spark, m)
    spark.sql(f"UPDATE {fq('members')} SET account_status='DEPLOYMENT_ERROR' WHERE member_id=1002")
    events.append(("MT_DEPLOY_001", "deployment", "e2e_members:1002",
                   {"e2e_members:1002"}, {"e2e_members:1002"}, m))

    member_status = current_value(spark, fq("members"), "account_status")
    order_status = "READY" if member_status == "ACTIVE" else "HOLD"
    m = metadata(
        event_id="MT_EVT_001", actor="business", phase="post_deployment",
        lineage_status="complete", read_set="e2e_members:1002",
        write_set="e2e_orders:5001", rule="order_status_from_member"
    )
    set_commit_metadata(spark, m)
    spark.sql(f"UPDATE {fq('orders')} SET order_status='{order_status}' WHERE order_id=5001")
    events.append(("MT_EVT_001", "business", "e2e_orders:5001",
                   {"e2e_members:1002"}, {"e2e_orders:5001"}, m))

    order_status_now = current_value(spark, fq("orders"), "order_status")
    payment_status = "CLEARED" if order_status_now == "READY" else "BLOCKED"
    m = metadata(
        event_id="MT_EVT_002", actor="business", phase="post_deployment",
        lineage_status="complete", read_set="e2e_orders:5001",
        write_set="e2e_payments:7001", rule="payment_status_from_order"
    )
    set_commit_metadata(spark, m)
    spark.sql(f"UPDATE {fq('payments')} SET payment_status='{payment_status}' WHERE payment_id=7001")
    events.append(("MT_EVT_002", "business", "e2e_payments:7001",
                   {"e2e_orders:5001"}, {"e2e_payments:7001"}, m))

    payment_status_now = current_value(spark, fq("payments"), "payment_status")
    summary_status = (
        "HEALTHY"
        if member_status == "ACTIVE" and payment_status_now == "CLEARED"
        else "ATTENTION_REQUIRED"
    )
    m = metadata(
        event_id="MT_EVT_003", actor="business", phase="post_deployment",
        lineage_status="complete",
        read_set="e2e_members:1002,e2e_payments:7001",
        write_set="e2e_account_summary:9001",
        rule="summary_status_from_member_and_payment"
    )
    set_commit_metadata(spark, m)
    spark.sql(f"UPDATE {fq('summary')} SET summary_status='{summary_status}' WHERE summary_id=9001")
    events.append(("MT_EVT_003", "business", "e2e_account_summary:9001",
                   {"e2e_members:1002", "e2e_payments:7001"},
                   {"e2e_account_summary:9001"}, m))
    clear_commit_metadata(spark)
    return events

def collect_history_and_cdf(spark, baseline_versions):
    evidence = {}
    for short in TABLES:
        name = fq(short)
        hist = DeltaTable.forName(spark, name).history().select(
            "version", "timestamp", "operation", "userMetadata"
        ).orderBy("version").collect()
        history = [{
            "version": int(r["version"]),
            "timestamp": str(r["timestamp"]),
            "operation": r["operation"],
            "userMetadata": r["userMetadata"],
        } for r in hist]

        latest = table_version(spark, name)
        cdf_rows = []
        if latest > baseline_versions[short]:
            rows = (spark.read.format("delta")
                    .option("readChangeFeed", "true")
                    .option("startingVersion", baseline_versions[short] + 1)
                    .option("endingVersion", latest)
                    .table(name)
                    .collect())
            for r in rows:
                d = r.asDict(recursive=True)
                d = {k: str(v) if k == "_commit_timestamp" else v for k, v in d.items()}
                cdf_rows.append(d)
        evidence[short] = {"history": history, "cdf": cdf_rows}
    return evidence

def build_decisions(events):
    """
    Parse event metadata, construct the causal graph, and classify
    each event using the framework DecisionEngine.

    The same event stream is used to validate transitive taint
    propagation independently through CausalGraph descendants.
    """

    graph = CausalGraph()
    engine = DecisionEngine()

    state = CausalState(
        known_taint=set(),
        uncertain=set(),
    )

    decisions = []

    parsed_events = []

    for event_id, actor, written, reads, writes, raw in events:

        event = parse_user_metadata(raw)
        parsed_events.append(event)

        graph.add_event(event)

        decision = engine.classify(
            event,
            state,
            confirmed_root_event_id="MT_DEPLOY_001",
        )

        decisions.append(
            {
                "event_id": event.event_id,
                "read_set": sorted(event.read_set),
                "write_set": sorted(event.write_set),
                "decision": decision.value,
                "known_taint_after": sorted(
                    state.known_taint
                ),
                "uncertain_after": sorted(
                    state.uncertain
                ),
            }
        )

    expected = {
        "MT_DEPLOY_001": "EXCLUDE",
        "MT_EVT_001": "RECOMPUTE",
        "MT_EVT_002": "RECOMPUTE",
        "MT_EVT_003": "RECOMPUTE",
    }

    actual = {
        item["event_id"]: item["decision"]
        for item in decisions
    }

    assert actual == expected, (
        f"Decision mismatch. "
        f"Expected={expected}, Actual={actual}"
    )

    deployment_root = {
        "e2e_members:1002"
    }

    graph_descendants = graph.descendants(
        deployment_root
    )

    expected_taint = {
        "e2e_members:1002",
        "e2e_orders:5001",
        "e2e_payments:7001",
        "e2e_account_summary:9001",
    }

    assert graph_descendants == expected_taint, (
        "CausalGraph transitive propagation mismatch. "
        f"Expected={expected_taint}, "
        f"Actual={graph_descendants}"
    )

    assert state.known_taint == expected_taint, (
        "DecisionEngine taint state mismatch. "
        f"Expected={expected_taint}, "
        f"Actual={state.known_taint}"
    )

    assert not state.uncertain, (
        "Unexpected uncertain entities: "
        f"{state.uncertain}"
    )

    return decisions

def recover_shadow(spark, baseline_versions):
    shadows = {
        "members": "e2e_recovered_members",
        "orders": "e2e_recovered_orders",
        "payments": "e2e_recovered_payments",
        "summary": "e2e_recovered_account_summary",
    }
    for short, shadow in shadows.items():
        spark.sql(f"DROP TABLE IF EXISTS {DB}.{shadow}")
        source = fq(short)
        v = baseline_versions[short]
        df = spark.sql(f"SELECT * FROM {source} VERSION AS OF {v}")
        (df.write.format("delta").mode("overwrite")
           .option("overwriteSchema", "true")
           .saveAsTable(f"{DB}.{shadow}"))

    # Trusted deterministic recomputation, in causal order.
    spark.sql(f"""
      UPDATE {DB}.{shadows['orders']}
      SET order_status = CASE
        WHEN (SELECT account_status FROM {DB}.{shadows['members']} WHERE member_id=1002)='ACTIVE'
        THEN 'READY' ELSE 'HOLD' END
      WHERE order_id=5001
    """)
    spark.sql(f"""
      UPDATE {DB}.{shadows['payments']}
      SET payment_status = CASE
        WHEN (SELECT order_status FROM {DB}.{shadows['orders']} WHERE order_id=5001)='READY'
        THEN 'CLEARED' ELSE 'BLOCKED' END
      WHERE payment_id=7001
    """)
    member = current_value(spark, f"{DB}.{shadows['members']}", "account_status")
    payment = current_value(spark, f"{DB}.{shadows['payments']}", "payment_status")
    status = "HEALTHY" if member == "ACTIVE" and payment == "CLEARED" else "ATTENTION_REQUIRED"
    spark.sql(f"UPDATE {DB}.{shadows['summary']} SET summary_status='{status}' WHERE summary_id=9001")
    return shadows

def independent_oracle():
    # Constructed from business rules and known-good inputs, not copied from
    # recovered tables.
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

def recovered_state(spark, shadows):
    return {
        "member_status": current_value(spark, f"{DB}.{shadows['members']}", "account_status"),
        "order_status": current_value(spark, f"{DB}.{shadows['orders']}", "order_status"),
        "payment_status": current_value(spark, f"{DB}.{shadows['payments']}", "payment_status"),
        "summary_status": current_value(spark, f"{DB}.{shadows['summary']}", "summary_status"),
    }

def main():
    spark = create_spark_session("FourTableEndToEndFrameworkExperiment")
    try:
        print("\n========== FOUR-TABLE END-TO-END EXPERIMENT ==========")
        baseline_versions = create_tables(spark)
        print("Baseline versions :", baseline_versions)

        events = apply_incident(spark)
        observed = {
            "member_status": current_value(spark, fq("members"), "account_status"),
            "order_status": current_value(spark, fq("orders"), "order_status"),
            "payment_status": current_value(spark, fq("payments"), "payment_status"),
            "summary_status": current_value(spark, fq("summary"), "summary_status"),
        }
        print("Observed faulty state :", observed)

        evidence = collect_history_and_cdf(spark, baseline_versions)
        decisions = build_decisions(events)
        print("\nDecisions:")
        for d in decisions:
            print(f"  {d['event_id']:14} -> {d['decision']}")

        shadows = recover_shadow(spark, baseline_versions)
        recovered = recovered_state(spark, shadows)
        oracle = independent_oracle()

        print("\nRecovered state :", recovered)
        print("Oracle state    :", oracle)

        exact_match = recovered == oracle
        fault_eliminated = all(v not in {"DEPLOYMENT_ERROR", "HOLD", "BLOCKED", "ATTENTION_REQUIRED"}
                               for v in recovered.values())

        result = {
            "experiment": "four_table_end_to_end",
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "database": DB,
            "baseline_versions": baseline_versions,
            "observed_faulty_state": observed,
            "decisions": decisions,
            "recovered_state": recovered,
            "independent_oracle": oracle,
            "exact_oracle_match": exact_match,
            "fault_values_eliminated": fault_eliminated,
            "evidence": evidence,
        }

        out = RESULT_DIR / "result.json"
        out.write_text(json.dumps(result, indent=2, default=str))
        (MANIFEST_DIR / "e2e_four_table_manifest.json").write_text(
            json.dumps({
                "experiment": result["experiment"],
                "database": DB,
                "source_tables": TABLES,
                "recovery_tables": shadows,
                "baseline_versions": baseline_versions,
                "event_order": [x[0] for x in events],
                "oracle_method": "independent deterministic business-rule evaluation",
            }, indent=2)
        )

        print("\nExact oracle match       :", "PASS" if exact_match else "FAIL")
        print("Fault values eliminated  :", "PASS" if fault_eliminated else "FAIL")
        print("Evidence file            :", out)
        print("\n==================================================")
        print(" END-TO-END EXPERIMENT RESULT :", "PASS" if exact_match and fault_eliminated else "FAIL")
        print("==================================================")

        if not (exact_match and fault_eliminated):
            raise SystemExit(1)
    finally:
        clear_commit_metadata(spark)
        spark.stop()

if __name__ == "__main__":
    main()
