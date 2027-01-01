"""Real Delta experiment: callbacks receive scope from planned lineage, not injection."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import random
import re
from time import perf_counter
import traceback
from uuid import uuid4

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from src.framework.framework import SelectiveRecoveryFramework
from src.recovery.provenance import recovery_commit_metadata
from src.recovery.rule_registry import RuleRegistry
from src.safety.deployment import DeploymentProfile

TABLES = ("members", "orders", "payments", "summary")
OFFSETS = dict(zip(TABLES, (0, 1000000, 2000000, 3000000)))
N = 5000

def csv(keys):
    return ",".join(map(str, sorted(keys)))

def names(table, ids):
    return ",".join(f"{table}:{i+OFFSETS[table]}" for i in sorted(ids))

def meta(event, writes, ids, reads=(), rule="", complete=True):
    return (f"event_id={event};deployment_id=PLAN_BOUND_V1;actor=pipeline;"
            f"lineage_status={'complete' if complete else 'incomplete'};"
            f"read_set={','.join(names(t, ids) for t in reads)};"
            f"write_set={names(writes, ids)};rule={rule}")

def sql(sp, query, metadata=None):
    with recovery_commit_metadata(sp, metadata):
        sp.sql(query).collect()

def versions(sp, db):
    return {t: int(DeltaTable.forName(sp, f"{db}.{t}").history(1).first()["version"])
            for t in TABLES}

def snapshots(sp, db):
    return {t: [tuple(r) for r in sp.table(f"{db}.{t}").orderBy("id").collect()]
            for t in TABLES}

def create(sp, db):
    sql(sp, f"CREATE DATABASE {db}")
    q = {
        "members": f"SELECT id, CAST(id % 97 + 1 AS BIGINT) AS score, 'original' AS note FROM range({N})",
        "orders": f"SELECT id+1000000 AS id, id AS member_id, score*2+id%7 AS amount, 'original' AS note FROM {db}.members",
        "payments": f"SELECT id+1000000 AS id, id AS order_id, amount*3+1 AS amount FROM {db}.orders",
        "summary": f"SELECT m.id+3000000 AS id, m.id AS member_id, p.id AS payment_id, m.score+p.amount AS value FROM {db}.members m JOIN {db}.payments p ON p.id=m.id+2000000",
    }
    for t in TABLES:
        sql(sp, f"CREATE TABLE {db}.{t} USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed=true) AS {q[t]}")

def derived_query(db, t, ids):
    # Legitimate transformations depend only on approved output keys and current upstream.
    queries = {
        "orders": f"SELECT o.id, m.score*2+m.id%7 AS amount FROM {db}.orders o JOIN {db}.members m ON m.id=o.member_id",
        "payments": f"SELECT p.id, o.amount*3+1 AS amount FROM {db}.payments p JOIN {db}.orders o ON o.id=p.order_id",
        "summary": f"SELECT s.id, m.score+p.amount AS value FROM {db}.summary s JOIN {db}.members m ON m.id=s.member_id JOIN {db}.payments p ON p.id=s.payment_id",
    }
    return f"SELECT * FROM ({queries[t]}) q WHERE id IN ({csv(ids)})"

def recompute(sp, db, t, ids, metadata=None):
    col = "value" if t == "summary" else "amount"
    query = derived_query(db, t, ids)
    sql(sp, f"MERGE INTO {db}.{t} dst USING ({query}) src ON dst.id=src.id "
            f"WHEN MATCHED THEN UPDATE SET dst.{col}=src.{col}", metadata)

def inject(sp, db, sampled, incomplete):
    # Injection harness intentionally separate from recovery registration.
    sql(sp, f"UPDATE {db}.members SET score=score+1000 WHERE id IN ({csv(sampled)})",
        meta("ROOT", "members", sampled, ("members",), "faulty_deployment"))
    root_time = DeltaTable.forName(sp, f"{db}.members").history(1).first()["timestamp"]
    for t, parents in (("orders", ("members",)), ("payments", ("orders",)), ("summary", ("members", "payments"))):
        recompute(sp, db, t, [i+OFFSETS[t] for i in sampled],
                  meta("DEP_"+t, t, sampled, parents, "rule_"+t,
                       complete=not (incomplete and t=="payments")))
    # Valid late transactions. These are distinct from the fault, not part of callback scope.
    sql(sp, f"UPDATE {db}.members SET note='late-valid' WHERE id={N-1}",
        meta("LATE_MEMBER", "members", [N-1], rule="late_note"))
    sql(sp, f"UPDATE {db}.orders SET note='late-valid' WHERE id={N-2+OFFSETS['orders']}",
        meta("LATE_ORDER", "orders", [N-2], rule="late_note"))
    return root_time

def scope_keys(action, table):
    if action.table_name != table or not action.write_set:
        raise ValueError("ABSTAIN: wrong table or empty planned write scope")
    ids = []
    for entity in action.write_set:
        m = re.fullmatch(re.escape(table)+r":([0-9]+)", entity)
        if not m:
            raise ValueError("ABSTAIN: malformed or cross-table planned scope")
        key = int(m.group(1))
        if not OFFSETS[table] <= key < OFFSETS[table]+N:
            raise ValueError("ABSTAIN: key outside declared table domain")
        ids.append(key)
    if len(set(ids)) != len(ids):
        raise ValueError("ABSTAIN: duplicate planned keys")
    return sorted(ids)

def recover(sp, db, root_time):
    """No injection seed, fault keys, expected snapshot or fault count passed here."""
    audit = []
    registry = RuleRegistry()
    for table in TABLES[1:]:
        def check_scope(action, table=table):
            scope_keys(action, table)
            return True
        def execute(spark, action, table=table):
            ids = scope_keys(action, table)
            audit.append({"event_id": action.event_id, "table": table, "keys": ids})
            # Do not use the metadata context inside the outer executor: no new metadata set.
            recompute(spark, db, table, ids)
        def validate(spark, action, table=table):
            ids = scope_keys(action, table)
            # Independent Python calculation using current trusted upstream records.
            col = "value" if table == "summary" else "amount"
            target = spark.table(f"{db}.{table}").where(f"id IN ({csv(ids)})").collect()
            if len(target) != len(ids) or {r.id for r in target} != set(ids):
                return False
            members = {r.id: r.score for r in spark.table(f"{db}.members").collect()}
            if table == "orders":
                return all(r.amount == 2*members[r.member_id] + r.member_id%7 for r in target)
            if table == "payments":
                orders = {r.id: r.amount for r in spark.table(f"{db}.orders").collect()}
                return all(r.amount == 3*orders[r.order_id]+1 for r in target)
            payments = {r.id: r.amount for r in spark.table(f"{db}.payments").collect()}
            return all(r[col] == members[r.member_id]+payments[r.payment_id] for r in target)
        rule = "rule_"+table
        registry.register_plan_bound(rule, execute, check_scope)
        registry.register_validator(rule, validate)
    fw = SelectiveRecoveryFramework(sp, default_key_columns=("id",), max_changed_rows=1000)
    result = fw.causal_recover(database=db, starting_table="members",
        estimated_fault_time=root_time, tables=TABLES, registry=registry,
        root_event_id="ROOT", root_key_columns=("id",), require_approval=False,
        deployment_profile=DeploymentProfile("isolated_synthetic"))
    return result, audit

def clean_oracle():
    # Clean-state model used solely after recovery; no input from retained data.
    out = {t: [] for t in TABLES}
    for i in range(N):
        score = i%97+1
        amount = 2*score+i%7
        pay = 3*amount+1
        out["members"].append((i, score, "late-valid" if i==N-1 else "original"))
        out["orders"].append((i+1000000, i, amount, "late-valid" if i==N-2 else "original"))
        out["payments"].append((i+2000000, i+1000000, pay))
        out["summary"].append((i+3000000, i, i+2000000, score+pay))
    return out

def scenario(sp, seed, count, incomplete):
    db = "planbound_"+uuid4().hex[:12]
    sampled = sorted(random.Random(seed).sample(range(N-2), count))
    create(sp, db)
    root_time = inject(sp, db, sampled, incomplete)
    before = snapshots(sp, db)
    v0 = versions(sp, db)
    start = perf_counter()
    result, audit = recover(sp, db, root_time)
    seconds = perf_counter()-start
    v1 = versions(sp, db)
    after = snapshots(sp, db)
    checks = {}
    footprint = {}
    if incomplete:
        checks = {"abstained": result["status"]=="ABSTAIN",
                  "no_callback_invoked": not audit,
                  "no_version_change": v0==v1,
                  "no_data_change": before==after}
    else:
        expected = clean_oracle()
        checks["recovery_pass"] = result["status"]=="PASS"
        checks["noncontiguous_sample"] = sampled[-1]-sampled[0]+1 > count
        checks["all_four_tables_exact"] = after==expected
        checks["late_transactions_preserved"] = (after["members"][-1][-1]=="late-valid" and after["orders"][-2][-1]=="late-valid")
        checks["all_three_callbacks_bound"] = len(audit)==3 and [a["table"] for a in audit]==list(TABLES[1:])
        checks["callback_ids_exact"] = all(a["keys"]==[i+OFFSETS[a["table"]] for i in sampled] for a in audit)
        plans = {a["event_id"]: a for a in result.get("actions", [])}
        checks["callback_ids_match_plan"] = all(a["keys"]==scope_keys(type("Action", (), plans[a["event_id"]])(), a["table"]) for a in audit) if checks["recovery_pass"] else False
        for t in TABLES:
            if v1[t]==v0[t]+1:
                rows = sp.sql(f"SELECT DISTINCT id FROM table_changes('{db}.{t}', {v1[t]}, {v1[t]})").collect()
                footprint[t] = sorted(r.id for r in rows)
            else:
                footprint[t] = []
            checks[f"{t}_exact_cdf_footprint"] = footprint[t]==[i+OFFSETS[t] for i in sampled]
    return {"seed":seed, "fault_count":count, "rows_per_table":N, "incomplete_lineage":incomplete,
            "database":db, "seconds":seconds, "versions_before":v0, "versions_after":v1,
            "checks":checks, "sampled_fault_ids":sampled, "callback_audit":audit,
            "cdf_footprint":footprint, "recovery_result":result,
            "result":"PASS" if all(checks.values()) else "FAIL"}

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--output", required=True, type=Path)
    ap.add_argument("--warehouse", required=True, type=Path)
    args=ap.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    builder = (SparkSession.builder.master("local[4]").appName("PlanBoundRecoveryValidation")
        .config("spark.sql.catalogImplementation","in-memory")
        .config("spark.sql.warehouse.dir",str(args.warehouse.resolve()))
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions","8").config("spark.ui.enabled","false"))
    sp=configure_spark_with_delta_pip(builder).getOrCreate()
    sp.sparkContext.setLogLevel("WARN")
    results=[]
    try:
        for seed, count, missing in ((20270101,10,False),(20270102,100,False),(20270103,500,False),(20270104,100,True)):
            print(f"SCENARIO seed={seed} count={count} incomplete={missing}",flush=True)
            try:
                record=scenario(sp,seed,count,missing)
            except Exception:
                record={"seed":seed,"fault_count":count,"incomplete_lineage":missing,"result":"ERROR","error":traceback.format_exc()}
            results.append(record)
            args.output.write_text(json.dumps({"timestamp_utc":datetime.now(timezone.utc).isoformat(),
                "spark_version":sp.version,"scenarios":results},indent=2,default=str))
            print("SCENARIO RESULT",record["result"],record.get("checks",record.get("error")),flush=True)
    finally:
        sp.stop()
    return 0 if len(results)==4 and all(r["result"]=="PASS" for r in results) else 1

if __name__=="__main__":
    raise SystemExit(main())
