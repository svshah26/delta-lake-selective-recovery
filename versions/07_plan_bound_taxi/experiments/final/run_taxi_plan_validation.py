"""One isolated run. The evaluation harness knows injected keys; recovery does not."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import random
from time import perf_counter
import traceback

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F
from src.framework.framework import SelectiveRecoveryFramework
from src.recovery.rule_registry import RuleRegistry
from src.safety.deployment import DeploymentProfile
from experiments.final import taxi_workload as w
from experiments.final.model import TABLES, DERIVED, DEPS, FAULT_DELTA, entities
from experiments.final.taxi_plan_model import scope_keys,expected_value,MAX_ACTION_KEYS

N=100000
K=100

def record(path,data):
    w.atom(path,data)

def matching_rows(sp, table, ids, columns):
    rows=sp.table(w.q(table)).where(F.col("id").isin(ids)).select("id",*columns).collect()
    if len(rows)!=len(ids) or {r.id for r in rows}!=set(ids):
        raise ValueError(f"Missing or duplicate {table} key in current inputs or output")
    return {r.id:r.asDict() for r in rows}

def validate_current(sp, action, table):
    ids=scope_keys(action,table)
    inputs={parent:matching_rows(sp,parent,ids,
                 ("fare_cents","tip_cents","zone","distance_milli") if parent=="trips" else ("value",))
            for parent in DEPS[table]}
    actual=matching_rows(sp,table,ids,("value",))
    return all(actual[key]["value"]==expected_value(table,key,inputs) for key in ids)

def recover(sp, root_time):
    """No injected IDs, seed, count, clean data, or oracle location passed to recovery."""
    registry=RuleRegistry()
    actual_calls=[]
    validated=[]
    for table in DERIVED:
        def scope(action, table=table):
            scope_keys(action,table)
            return True
        def fn(session, action, table=table):
            ids=scope_keys(action,table)
            actual_calls.append({"table":table,"event_id":action.event_id,"ids":ids})
            w.merge(session,table,ids)
        def validation(session, action, table=table):
            ok=validate_current(session,action,table)
            validated.append({"table":table,"event_id":action.event_id,"ids":scope_keys(action,table),"passed":ok})
            return ok
        registry.register_plan_bound("rule_"+table,fn,scope)
        registry.register_validator("rule_"+table,validation)
    start=perf_counter()
    result=SelectiveRecoveryFramework(sp,max_changed_rows=MAX_ACTION_KEYS).causal_recover(
        database=w.DB,starting_table="trips",estimated_fault_time=root_time,
        tables=TABLES,registry=registry,root_event_id="ROOT",root_key_columns=("id",),
        require_approval=False,deployment_profile=DeploymentProfile("isolated_synthetic"))
    return result,actual_calls,validated,perf_counter()-start

def inject(sp,run,ids):
    for table in DERIVED:
        w.create(sp,table,w.selection(table))
    w.sql(sp,f"UPDATE {w.q('trips')} SET fare_cents=fare_cents+{FAULT_DELTA} WHERE id IN ("+
          ",".join(map(str,ids))+")",w.md("ROOT","deployment",entities("trips",ids),entities("trips",ids),"fault_fare"))
    root=DeltaTable.forName(sp,w.q("trips")).history(1).first()
    for i,label in [(N-1,"VALID_A"),(N-2,"VALID_B")]:
        w.sql(sp,f"UPDATE {w.q('trips')} SET note='{label}' WHERE id={i}",
              w.md(label,"business",entities("trips",[i]),entities("trips",[i]),"note"))
    for table in DERIVED:
        w.merge(sp,table,ids,w.meta_for(table,ids,"DEP_","pipeline"))
    sp.read.parquet(str(run/"late_file")).withColumn("note",F.lit("BASE")).createOrReplaceTempView("late_seed")
    w.sql(sp,f"INSERT INTO {w.q('trips')} SELECT * FROM late_seed",
          w.md("LATE_TRIP","business",[],entities("trips",[N]),"ingest"))
    for t in DERIVED:
        w.sql(sp,f"INSERT INTO {w.q(t)} {w.selection(t,[N])}",w.meta_for(t,[N],"LATE_","business"))
    return root["timestamp"]

def footprint(sp, table, before, after):
    if after!=before+1:
        return {"version_increment":after-before,"rows":[]}
    rows=sp.sql(f"SELECT id,_change_type FROM table_changes('{w.q(table)}',{after},{after})").collect()
    return {"version_increment":after-before,
            "preimage_ids":sorted(r.id for r in rows if r["_change_type"]=="update_preimage"),
            "postimage_ids":sorted(r.id for r in rows if r["_change_type"]=="update_postimage"),
            "other_types":sorted(set(r["_change_type"] for r in rows if r["_change_type"] not in ("update_preimage","update_postimage"))),
            "row_count":len(rows)}

def trial(sp,run,evidence,source,seed):
    ids=sorted(random.Random(seed).sample(range(N-2),K))
    payload={"seed":seed,"fault_ids":ids,"fault_count":K,"rows_per_table":N+1,
             "total_rows_expected":(N+1)*len(TABLES),"spark_version":sp.version,
             "catalog":sp.conf.get("spark.sql.catalogImplementation"),"master":sp.sparkContext.master}
    record(evidence/"scenario.json",payload)
    w.ingest(sp,run,N,source)
    root_time=inject(sp,run,ids)
    before=w.versions(sp)
    # This is a separate evaluation function, never a registered callback.
    corrupt=w.oracle(sp,run,N,K,corrupt=True,affected_ids=ids)
    preclean=w.oracle(sp,run,N,K)
    payload.update(root_time=root_time,versions_before=before,corrupt_oracle=corrupt,pre_recovery_clean_oracle=preclean)
    record(evidence/"scenario.json",payload)
    if not w.check_all(corrupt) or any(x["missing"]!=K or x["unexpected"]!=K for x in preclean.values()):
        raise ValueError("Fault injection failed independent pre-recovery oracle")
    result,calls,validators,elapsed=recover(sp,root_time)
    after=w.versions(sp)
    payload.update(recovery_result=result,callback_audit=calls,validator_audit=validators,recovery_seconds=elapsed,versions_after=after)
    record(evidence/"scenario.json",payload)
    # Fail closed, retain evidence. Do not repair failures in the evaluation harness.
    if result["status"]!="PASS":
        raise RuntimeError("Recovery failed: "+str(result["status"]))
    actions={a["table_name"]:set(a["write_set"]) for a in result.get("actions",[]) if a["decision"] in ("EXCLUDE","RECOMPUTE")}
    cdf={t:footprint(sp,t,before[t],after[t]) for t in TABLES}
    full=w.oracle(sp,run,N,K)
    counts={t:sp.table(w.q(t)).count() for t in TABLES}
    expected_events=["ROOT"]+["DEP_"+t for t in DERIVED]
    valid_notes={r.id:r.note for r in sp.table(w.q("trips")).where(F.col("id").isin([N-2,N-1,N])).select("id","note").collect()}
    late_presence={t:sp.table(w.q(t)).where(F.col("id")==N).count() for t in TABLES}
    checks={
        "noncontiguous_sample":ids[-1]-ids[0]+1>K,
        "corrupt_oracle_exact":w.check_all(corrupt),
        "fault_scope_before_exact":all(x["missing"]==x["unexpected"]==K for x in preclean.values()),
        "planned_scope_exact":actions=={t:set(entities(t,ids)) for t in TABLES},
        "execution_order":result.get("executed_events")==expected_events,
        "five_callbacks_exact":len(calls)==5 and [a["table"] for a in calls]==list(DERIVED) and all(a["ids"]==ids for a in calls),
        "validators_exact":len(validators)==5 and all(a["passed"] and a["ids"]==ids for a in validators),
        "full_independent_oracle":w.check_all(full),
        "expected_table_counts":all(n==N+1 for n in counts.values()),
        "late_and_valid_transactions_preserved":valid_notes=={N-2:"VALID_B",N-1:"VALID_A",N:"BASE"} and all(x==1 for x in late_presence.values()),
        "one_commit_per_table":all(after[t]==before[t]+1 for t in TABLES),
        "no_writes_during_evaluation":w.versions(sp)==after,
    }
    for table,f in cdf.items():
        checks[table+"_exact_cdf"]=f.get("preimage_ids")==ids and f.get("postimage_ids")==ids and not f.get("other_types") and f.get("row_count")==2*K
    payload.update(cdf_footprint=cdf,final_oracle=full,rows_by_table=counts,valid_notes=valid_notes,late_presence=late_presence,checks=checks,
                   result="PASS" if all(checks.values()) else "FAIL",
                   timestamp_utc=datetime.now(timezone.utc).isoformat())
    record(evidence/"scenario.json",payload)
    print("SCENARIO",seed,payload["result"],json.dumps(checks),flush=True)
    return all(checks.values())

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--source",required=True)
    p.add_argument("--seed",type=int,required=True)
    p.add_argument("--work",type=Path,required=True)
    p.add_argument("--evidence",type=Path,required=True)
    a=p.parse_args()
    a.work=a.work.resolve();a.evidence=a.evidence.resolve()
    a.work.mkdir(parents=True,exist_ok=True);a.evidence.mkdir(parents=True,exist_ok=True)
    builder=(SparkSession.builder.master("local[4]").appName("NYCTaxiPlanBound")
        .config("spark.sql.catalogImplementation","in-memory")
        .config("spark.sql.warehouse.dir",(a.work/"warehouse").as_uri())
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions","4").config("spark.sql.session.timeZone","UTC")
        .config("spark.ui.enabled","false").config("spark.ui.showConsoleProgress","false"))
    sp=configure_spark_with_delta_pip(builder).getOrCreate()
    sp.sparkContext.setLogLevel("WARN")
    try:
        return 0 if trial(sp,a.work,a.evidence,a.source,a.seed) else 1
    except Exception:
        (a.evidence/"error.txt").write_text(traceback.format_exc())
        raise
    finally:
        sp.stop()

if __name__=="__main__":
    raise SystemExit(main())
