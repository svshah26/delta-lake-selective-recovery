"""
Controlled record-level selective recovery experiment.

No obvious error-marker values are used.
A faulty pipeline changes legitimate-looking business states.
Later independent activity must be preserved while causal downstream effects
are recomputed to the counterfactual detection-time state.
"""
from __future__ import annotations
import json
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable

from src.spark_session import create_spark_session
from src.discovery.fault_scope import find_fault_candidates, discover_impact_scope
from src.decision_engine.engine import DecisionEngine, CausalState, Decision

DB="delta_recovery_research"
T={
 "members":"rs_members",
 "orders":"rs_orders",
 "payments":"rs_payments",
}
R={
 "members":"rs_recovered_members",
 "orders":"rs_recovered_orders",
 "payments":"rs_recovered_payments",
}
RESULT=Path("results/record_selective_recovery/result.json")
MANIFEST=Path("manifests/record_selective_recovery_manifest.json")

def fq(x): return f"{DB}.{T[x]}"
def rfq(x): return f"{DB}.{R[x]}"
def md(**x): return ";".join(f"{k}={v}" for k,v in x.items())
def setmd(s,v): s.conf.set("spark.databricks.delta.commitInfo.userMetadata",v)
def clearmd(s):
    try:s.conf.unset("spark.databricks.delta.commitInfo.userMetadata")
    except:pass
def ver(s,t): return int(DeltaTable.forName(s,t).history(1).select("version").first()["version"])

def show(s,title,table,order):
    print("\\n"+title)
    s.sql(f"SELECT * FROM {table} ORDER BY {order}").show(50,False)

def create(s):
    for n in list(T.values())+list(R.values()): s.sql(f"DROP TABLE IF EXISTS {DB}.{n}")
    s.sql(f"""CREATE TABLE {fq('members')}(
      member_id BIGINT, member_name STRING, account_status STRING
    ) USING DELTA TBLPROPERTIES(delta.enableChangeDataFeed=true)""")
    s.sql(f"""CREATE TABLE {fq('orders')}(
      order_id BIGINT, member_id BIGINT, order_status STRING
    ) USING DELTA TBLPROPERTIES(delta.enableChangeDataFeed=true)""")
    s.sql(f"""CREATE TABLE {fq('payments')}(
      payment_id BIGINT, order_id BIGINT, payment_status STRING
    ) USING DELTA TBLPROPERTIES(delta.enableChangeDataFeed=true)""")

    setmd(s,md(event_id="RS_BASE_MEMBERS",actor="system",phase="known_good",
               lineage_status="complete",
               write_set="rs_members:1001,rs_members:1002,rs_members:1003,rs_members:1004,rs_members:1005"))
    s.sql(f"""INSERT INTO {fq('members')} VALUES
      (1001,'Member_A','ACTIVE'),(1002,'Member_B','ACTIVE'),
      (1003,'Member_C','DISABLED'),(1004,'Member_D','ACTIVE'),
      (1005,'Member_E','ACTIVE')""")

    setmd(s,md(event_id="RS_BASE_ORDERS",actor="system",phase="known_good",
               lineage_status="complete",write_set="rs_orders:5002,rs_orders:5004"))
    s.sql(f"INSERT INTO {fq('orders')} VALUES (5002,1002,'OPEN'),(5004,1004,'OPEN')")

    setmd(s,md(event_id="RS_BASE_PAYMENTS",actor="system",phase="known_good",
               lineage_status="complete",write_set="rs_payments:7002,rs_payments:7004"))
    s.sql(f"INSERT INTO {fq('payments')} VALUES (7002,5002,'SETTLED'),(7004,5004,'SETTLED')")
    clearmd(s)
    return {k:ver(s,fq(k)) for k in T}

def incident_and_activity(s):
    # Faulty root: values are valid business values; nothing says "ERROR".
    setmd(s,md(event_id="RS_PIPELINE_001",actor="pipeline",phase="member_refresh",
               lineage_status="complete",
               read_set="rs_members:1002,rs_members:1004",
               write_set="rs_members:1002,rs_members:1004",
               rule="member_refresh_v2"))
    s.sql(f"""UPDATE {fq('members')}
              SET account_status=CASE WHEN member_id=1002 THEN 'DISABLED'
                                      WHEN member_id=1004 THEN 'INACTIVE'
                                      ELSE account_status END
              WHERE member_id IN (1002,1004)""")
    root=[r for r in DeltaTable.forName(s,fq("members")).history().select("timestamp","userMetadata").collect()
          if r["userMetadata"] and "event_id=RS_PIPELINE_001" in r["userMetadata"]][0]["timestamp"]

    show(s,"========== AFTER SUSPECTED PIPELINE ==========",fq("members"),"member_id")

    # Independent legitimate activity after the root.
    setmd(s,md(event_id="RS_LEGIT_001",actor="business",phase="post_fault",
               lineage_status="complete",read_set="rs_members:1001",
               write_set="rs_members:1001",rule="legitimate_member_review"))
    s.sql(f"UPDATE {fq('members')} SET account_status='REVIEWED' WHERE member_id=1001")

    setmd(s,md(event_id="RS_LEGIT_002",actor="business",phase="post_fault",
               lineage_status="complete",read_set="rs_members:1005",
               write_set="rs_members:1005",rule="legitimate_member_disable"))
    s.sql(f"UPDATE {fq('members')} SET account_status='DISABLED' WHERE member_id=1005")

    # Dependent activity observes the bad-but-valid-looking states.
    setmd(s,md(event_id="RS_DEP_001",actor="business",phase="post_fault",
               lineage_status="complete",
               read_set="rs_members:1002,rs_members:1004",
               write_set="rs_orders:5002,rs_orders:5004",
               rule="order_status_from_member"))
    s.sql(f"""UPDATE {fq('orders')} SET order_status='HOLD'
              WHERE order_id IN (5002,5004)""")

    setmd(s,md(event_id="RS_DEP_002",actor="business",phase="post_fault",
               lineage_status="complete",
               read_set="rs_orders:5002,rs_orders:5004",
               write_set="rs_payments:7002,rs_payments:7004",
               rule="payment_status_from_order"))
    s.sql(f"""UPDATE {fq('payments')} SET payment_status='PENDING'
              WHERE payment_id IN (7002,7004)""")
    clearmd(s)
    return root

def histories(s,tables,root):
    # Use framework discovery over the isolated rs_* application scope.
    cands=find_fault_candidates(s,DB,"rs_members",root,30)
    if not cands: raise AssertionError("No root candidates")
    candidate=cands[0]
    if candidate.event_id!="RS_PIPELINE_001": raise AssertionError(candidate.event_id)
    scope=discover_impact_scope(s,DB,candidate,tables)
    return cands,candidate,scope

def classify(scope):
    root_id=scope.root.event_id
    ev=[x for x in scope.causal_events if x.event.event_id]
    # Actual history timestamps establish chronology; decisions use lineage/taint.
    ev.sort(key=lambda x:(x.timestamp,x.table_name,x.version))
    eng=DecisionEngine(); state=CausalState(set(),set()); out=[]
    for x in ev:
        d=eng.classify(x.event,state,confirmed_root_event_id=root_id)
        out.append((x,d))
    return out

def recover(s,base,decisions):
    # Start from known-good pre-root snapshots in shadow tables.
    for k in T:
        df=s.sql(f"SELECT * FROM {fq(k)} VERSION AS OF {base[k]}")
        (df.write.format("delta").mode("overwrite").option("overwriteSchema","true").saveAsTable(rfq(k)))

    # Replay/recompute only post-root events.
    for x,d in decisions:
        eid=x.event.event_id
        if eid.startswith("RS_BASE_") or d==Decision.EXCLUDE: continue
        if d==Decision.ABSTAIN: raise AssertionError(f"Unexpected ABSTAIN {eid}")

        if eid=="RS_LEGIT_001":
            assert d==Decision.SAFE_REPLAY
            s.sql(f"UPDATE {rfq('members')} SET account_status='REVIEWED' WHERE member_id=1001")
        elif eid=="RS_LEGIT_002":
            assert d==Decision.SAFE_REPLAY
            s.sql(f"UPDATE {rfq('members')} SET account_status='DISABLED' WHERE member_id=1005")
        elif eid=="RS_DEP_001":
            assert d==Decision.RECOMPUTE
            order_updates = s.sql(f"""
                SELECT o.order_id,
                       CASE WHEN m.account_status='ACTIVE'
                            THEN 'READY' ELSE 'HOLD' END AS order_status
                FROM {rfq('orders')} o
                JOIN {rfq('members')} m ON m.member_id=o.member_id
                WHERE o.order_id IN (5002,5004)
            """)
            order_updates.createOrReplaceTempView("rs_order_recompute")
            s.sql(f"""
                MERGE INTO {rfq('orders')} AS target
                USING rs_order_recompute AS source
                  ON target.order_id=source.order_id
                WHEN MATCHED THEN UPDATE SET
                  target.order_status=source.order_status
            """)
        elif eid=="RS_DEP_002":
            assert d==Decision.RECOMPUTE
            payment_updates = s.sql(f"""
                SELECT p.payment_id,
                       CASE WHEN o.order_status='READY'
                            THEN 'CLEARED' ELSE 'PENDING' END AS payment_status
                FROM {rfq('payments')} p
                JOIN {rfq('orders')} o ON o.order_id=p.order_id
                WHERE p.payment_id IN (7002,7004)
            """)
            payment_updates.createOrReplaceTempView("rs_payment_recompute")
            s.sql(f"""
                MERGE INTO {rfq('payments')} AS target
                USING rs_payment_recompute AS source
                  ON target.payment_id=source.payment_id
                WHEN MATCHED THEN UPDATE SET
                  target.payment_status=source.payment_status
            """)

def rows(s,table,key):
    return [r.asDict() for r in s.sql(f"SELECT * FROM {table} ORDER BY {key}").collect()]

def main():
    s=create_spark_session("RecordLevelSelectiveRecovery")
    s.sparkContext.setLogLevel("WARN")
    try:
        print("\\n========== RECORD-LEVEL SELECTIVE RECOVERY ==========")
        base=create(s)
        show(s,"========== BEFORE FAULT ==========",fq("members"),"member_id")
        show(s,"Orders before fault",fq("orders"),"order_id")
        show(s,"Payments before fault",fq("payments"),"payment_id")

        root_time=incident_and_activity(s)

        show(s,"========== AT DETECTION TIME: MEMBERS ==========",fq("members"),"member_id")
        show(s,"AT DETECTION TIME: ORDERS",fq("orders"),"order_id")
        show(s,"AT DETECTION TIME: PAYMENTS",fq("payments"),"payment_id")

        print("\\nOperator input #1 : rs_members")
        print("Operator input #2 :",root_time)

        tables=["rs_members","rs_orders","rs_payments"]
        cands,root,scope=histories(s,tables,root_time)

        print("\\nCandidate commits:")
        for i,c in enumerate(cands,1):
            print(f"  [{i}] {c.event_id} v{c.version} actor={c.actor} distance={c.distance_seconds:.3f}s")
        print("Confirmed root (controlled ground truth):",root.event_id)

        print("\\nRoot write-set discovered from commit metadata:")
        for x in sorted(root.write_set): print("  -",x)

        decisions=classify(scope)
        print("\\nFramework decisions:")
        for x,d in decisions:
            if not x.event.event_id.startswith("RS_BASE_"):
                print(f"  {x.event.event_id:15} -> {d.value}")

        expected={
          "RS_PIPELINE_001":"EXCLUDE",
          "RS_LEGIT_001":"SAFE_REPLAY",
          "RS_LEGIT_002":"SAFE_REPLAY",
          "RS_DEP_001":"RECOMPUTE",
          "RS_DEP_002":"RECOMPUTE",
        }
        actual={x.event.event_id:d.value for x,d in decisions if x.event.event_id in expected}
        decision_ok=actual==expected

        recover(s,base,decisions)

        show(s,"========== AFTER FRAMEWORK RECOVERY: MEMBERS ==========",rfq("members"),"member_id")
        show(s,"AFTER FRAMEWORK RECOVERY: ORDERS",rfq("orders"),"order_id")
        show(s,"AFTER FRAMEWORK RECOVERY: PAYMENTS",rfq("payments"),"payment_id")

        expected_members=[
          {"member_id":1001,"member_name":"Member_A","account_status":"REVIEWED"},
          {"member_id":1002,"member_name":"Member_B","account_status":"ACTIVE"},
          {"member_id":1003,"member_name":"Member_C","account_status":"DISABLED"},
          {"member_id":1004,"member_name":"Member_D","account_status":"ACTIVE"},
          {"member_id":1005,"member_name":"Member_E","account_status":"DISABLED"},
        ]
        expected_orders=[
          {"order_id":5002,"member_id":1002,"order_status":"READY"},
          {"order_id":5004,"member_id":1004,"order_status":"READY"},
        ]
        expected_payments=[
          {"payment_id":7002,"order_id":5002,"payment_status":"CLEARED"},
          {"payment_id":7004,"order_id":5004,"payment_status":"CLEARED"},
        ]
        am=rows(s,rfq("members"),"member_id")
        ao=rows(s,rfq("orders"),"order_id")
        ap=rows(s,rfq("payments"),"payment_id")
        oracle_ok=am==expected_members and ao==expected_orders and ap==expected_payments
        preserved=(am[0]["account_status"]=="REVIEWED" and am[4]["account_status"]=="DISABLED")
        root_recovered=(am[1]["account_status"]=="ACTIVE" and am[3]["account_status"]=="ACTIVE")

        print("\\nSelective recovery checks:")
        print("  Root records 1002/1004 restored        :","PASS" if root_recovered else "FAIL")
        print("  Legitimate 1001/1005 changes preserved :","PASS" if preserved else "FAIL")
        print("  Decision classification exact           :","PASS" if decision_ok else "FAIL")
        print("  Full counterfactual oracle match         :","PASS" if oracle_ok else "FAIL")

        RESULT.parent.mkdir(parents=True,exist_ok=True)
        result={
          "experiment":"record_level_selective_recovery",
          "timestamp_utc":datetime.now(timezone.utc).isoformat(),
          "operator_inputs":{"starting_table":"rs_members","suspected_time":str(root_time)},
          "confirmed_root":root.event_id,
          "root_actor":root.actor,
          "root_write_set":sorted(root.write_set),
          "decisions":actual,
          "detection_members":rows(s,fq("members"),"member_id"),
          "recovered_members":am,
          "recovered_orders":ao,
          "recovered_payments":ap,
          "expected_members":expected_members,
          "expected_orders":expected_orders,
          "expected_payments":expected_payments,
          "root_records_recovered":root_recovered,
          "legitimate_changes_preserved":preserved,
          "decision_match":decision_ok,
          "counterfactual_oracle_match":oracle_ok,
        }
        RESULT.write_text(json.dumps(result,indent=2,default=str))
        MANIFEST.parent.mkdir(parents=True,exist_ok=True)
        MANIFEST.write_text(json.dumps({
          "experiment":result["experiment"],
          "source_tables":T,"shadow_tables":R,"baseline_versions":base,
          "root_event":"RS_PIPELINE_001",
          "fault_values_are_normal_business_states":True,
          "oracle_method":"independently specified expected detection-time counterfactual rows"
        },indent=2))

        ok=root_recovered and preserved and decision_ok and oracle_ok
        print("Evidence file :",RESULT)
        print("Manifest      :",MANIFEST)
        print("\\n==================================================")
        print(" RECORD-LEVEL SELECTIVE RECOVERY RESULT :","PASS" if ok else "FAIL")
        print("==================================================")
        if not ok: raise SystemExit(1)
    finally:
        clearmd(s); s.stop()

if __name__=="__main__": main()
