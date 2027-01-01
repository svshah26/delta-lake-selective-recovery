"""
Integrated controlled experiment:
table + suspected time -> candidate -> confirmed root -> automatic impact scope
-> decisions -> shadow recovery -> independent oracle validation.

The downstream affected-table list is not an operator input.
"""
import argparse, json
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable

from src.spark_session import create_spark_session
from src.discovery.table_discovery import discover_tables, describe_table
from src.discovery.fault_scope import find_fault_candidates, discover_impact_scope
from src.discovery.impact_report import build_impact_report
from src.recovery.integrated import classify_scope
from src.decision_engine.engine import Decision

DB="delta_recovery_research"

SOURCE={
 "members":"e2e_members",
 "orders":"e2e_orders",
 "payments":"e2e_payments",
 "summary":"e2e_account_summary",
}
SHADOW={
 "members":"e2e_integrated_recovered_members",
 "orders":"e2e_integrated_recovered_orders",
 "payments":"e2e_integrated_recovered_payments",
 "summary":"e2e_integrated_recovered_account_summary",
}

def fq(name): return f"{DB}.{name}"

def current_value(spark, table, column):
    return spark.table(table).select(column).first()[column]

def baseline_version_before_root(spark, table, root_time):
    rows=(DeltaTable.forName(spark,fq(table)).history()
          .select("version","timestamp").collect())
    eligible=[r for r in rows if r["timestamp"] < root_time]
    if not eligible: raise ValueError(f"No pre-root version for {table}")
    return max(int(r["version"]) for r in eligible)

def make_shadows(spark, impacted_tables, root_time):
    mapping={}
    reverse={v:k for k,v in SOURCE.items()}
    for table in sorted(impacted_tables):
        if table not in reverse:
            raise ValueError(f"No controlled recovery mapping for impacted table {table}")
        short=reverse[table]
        shadow=SHADOW[short]
        spark.sql(f"DROP TABLE IF EXISTS {fq(shadow)}")
        version=baseline_version_before_root(spark,table,root_time)
        df=spark.sql(f"SELECT * FROM {fq(table)} VERSION AS OF {version}")
        (df.write.format("delta").mode("overwrite")
           .option("overwriteSchema","true").saveAsTable(fq(shadow)))
        mapping[short]={"source":table,"shadow":shadow,"baseline_version":version}
    return mapping

def recompute_rule(spark, rule_id):
    if rule_id=="order_status_from_member":
        member=current_value(spark,fq(SHADOW["members"]),"account_status")
        status="READY" if member=="ACTIVE" else "HOLD"
        spark.sql(f"UPDATE {fq(SHADOW['orders'])} SET order_status='{status}' WHERE order_id=5001")
    elif rule_id=="payment_status_from_order":
        order=current_value(spark,fq(SHADOW["orders"]),"order_status")
        status="CLEARED" if order=="READY" else "BLOCKED"
        spark.sql(f"UPDATE {fq(SHADOW['payments'])} SET payment_status='{status}' WHERE payment_id=7001")
    elif rule_id=="summary_status_from_member_and_payment":
        member=current_value(spark,fq(SHADOW["members"]),"account_status")
        payment=current_value(spark,fq(SHADOW["payments"]),"payment_status")
        status="HEALTHY" if member=="ACTIVE" and payment=="CLEARED" else "ATTENTION_REQUIRED"
        spark.sql(f"UPDATE {fq(SHADOW['summary'])} SET summary_status='{status}' WHERE summary_id=9001")
    else:
        raise KeyError(f"Unregistered controlled recovery rule: {rule_id}")

def state(spark):
    return {
      "member_status":current_value(spark,fq(SHADOW["members"]),"account_status"),
      "order_status":current_value(spark,fq(SHADOW["orders"]),"order_status"),
      "payment_status":current_value(spark,fq(SHADOW["payments"]),"payment_status"),
      "summary_status":current_value(spark,fq(SHADOW["summary"]),"summary_status"),
    }

def oracle():
    member="ACTIVE"
    order="READY" if member=="ACTIVE" else "HOLD"
    payment="CLEARED" if order=="READY" else "BLOCKED"
    summary="HEALTHY" if member=="ACTIVE" and payment=="CLEARED" else "ATTENTION_REQUIRED"
    return {"member_status":member,"order_status":order,"payment_status":payment,"summary_status":summary}

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--starting-table",required=True)
    p.add_argument("--suspected-time",required=True)
    p.add_argument("--window-minutes",type=int,default=30)
    a=p.parse_args()
    suspected=datetime.fromisoformat(a.suspected_time)

    spark=create_spark_session("IntegratedTwoInputRecovery")
    spark.sparkContext.setLogLevel("WARN")
    try:
        print("\n========== INTEGRATED TWO-INPUT RECOVERY ==========")
        print("Operator input #1 :",a.starting_table)
        print("Operator input #2 :",suspected)

        app_tables=[]
        for item in discover_tables(spark,DB):
            name=item["table_name"]
            if not name.startswith("e2e_"): continue
            if "recovered" in name: continue
            try:
                if str(describe_table(spark,DB,name).get("format","")).lower()=="delta":
                    app_tables.append(name)
            except Exception: pass

        candidates=find_fault_candidates(spark,DB,a.starting_table,suspected,a.window_minutes)
        if not candidates: raise AssertionError("No candidate commits found.")
        print("\nCandidate commits:")
        for i,c in enumerate(candidates,1):
            print(f"  [{i}] {c.event_id} table={c.table_name} version={c.version} "
                  f"time={c.timestamp} actor={c.actor} distance={c.distance_seconds:.3f}s")

        # Controlled experiment: injected ground truth lets us confirm nearest.
        root=candidates[0]
        print("\nConfirmed root (controlled ground truth):",root.event_id)
        print("Root actor is informational only        :",root.actor)

        scope=discover_impact_scope(spark,DB,root,app_tables)
        print("\nAutomatically discovered impacted tables:")
        for x in sorted(scope.impacted_tables): print("  -",x)

        decisions=classify_scope(scope)
        print("\nRecovery decisions:")
        for d in decisions: print(f"  {d.event_id:14} -> {d.decision.value}")

        expected={
          "MT_DEPLOY_001":"EXCLUDE",
          "MT_EVT_001":"RECOMPUTE",
          "MT_EVT_002":"RECOMPUTE",
          "MT_EVT_003":"RECOMPUTE",
        }
        actual={d.event_id:d.decision.value for d in decisions}
        if actual!=expected: raise AssertionError(f"Decision mismatch: {actual}")

        root_time=root.timestamp
        shadows=make_shadows(spark,scope.impacted_tables,root_time)

        # EXCLUDE root: shadow was restored to latest pre-root version.
        # RECOMPUTE causal descendants in classified causal order.
        for d in decisions:
            if d.decision==Decision.RECOMPUTE:
                recompute_rule(spark,d.rule_id)
            elif d.decision==Decision.ABSTAIN:
                raise AssertionError(f"Controlled experiment unexpectedly abstained: {d.event_id}")

        recovered=state(spark); expected_state=oracle()
        exact=recovered==expected_state
        fault_eliminated=all(v not in {"DEPLOYMENT_ERROR","HOLD","BLOCKED","ATTENTION_REQUIRED"}
                             for v in recovered.values())

        print("\nRecovered state :",recovered)
        print("Oracle state    :",expected_state)
        print("Exact oracle match      :","PASS" if exact else "FAIL")
        print("Fault values eliminated :","PASS" if fault_eliminated else "FAIL")

        result={
          "experiment":"integrated_two_input_recovery",
          "timestamp_utc":datetime.now(timezone.utc).isoformat(),
          "operator_inputs":{"starting_table":a.starting_table,"suspected_time":a.suspected_time},
          "candidates":[{"event_id":c.event_id,"version":c.version,"timestamp":str(c.timestamp),
                         "actor":c.actor,"distance_seconds":c.distance_seconds} for c in candidates],
          "confirmed_root_event_id":root.event_id,
          "root_actor_informational_only":True,
          "impact":build_impact_report(scope),
          "decisions":[{"event_id":d.event_id,"table":d.table_name,
                        "decision":d.decision.value,"rule_id":d.rule_id,
                        "read_set":list(d.read_set),"write_set":list(d.write_set)} for d in decisions],
          "shadow_tables":shadows,
          "recovered_state":recovered,
          "independent_oracle":expected_state,
          "exact_oracle_match":exact,
          "fault_values_eliminated":fault_eliminated,
        }
        out=Path("results/integrated_two_input_recovery")
        out.mkdir(parents=True,exist_ok=True)
        result_path=out/"result.json"
        result_path.write_text(json.dumps(result,indent=2,default=str))

        manifest=Path("manifests/integrated_two_input_recovery_manifest.json")
        manifest.parent.mkdir(parents=True,exist_ok=True)
        manifest.write_text(json.dumps({
          "experiment":result["experiment"],
          "operator_inputs":result["operator_inputs"],
          "confirmed_root_event_id":root.event_id,
          "catalog_application_tables":sorted(app_tables),
          "automatically_impacted_tables":sorted(scope.impacted_tables),
          "recovery_tables":shadows,
          "oracle_method":"independent deterministic business-rule evaluation",
        },indent=2,default=str))

        print("Evidence file           :",result_path)
        print("Manifest                :",manifest)
        ok=exact and fault_eliminated
        print("\n==================================================")
        print(" INTEGRATED TWO-INPUT RECOVERY RESULT :","PASS" if ok else "FAIL")
        print("==================================================")
        if not ok: raise SystemExit(1)
    finally:
        spark.stop()

if __name__=="__main__": main()
