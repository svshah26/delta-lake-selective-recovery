"""Phase 4: isolated paired profiling and incident safety. No production inputs."""
import argparse
import csv
import json
import random
import shutil
import statistics
import traceback
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4
from unittest.mock import patch

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from experiments.benchmarks import run_enterprise as ent
from enterprise_model import TABLES, MUTABLE, expected_sql, ORDER_FANOUT
from src.framework import framework
from src.safety.deployment import DeploymentProfile
from experiments.advanced.profiling import profile_recovery
from src.recovery.rule_registry import RuleRegistry

def recover(sp, db, root_time, registry, k):
    return framework.SelectiveRecoveryFramework(sp,max_changed_rows=k).causal_recover(
        database=db, starting_table="members", estimated_fault_time=root_time,
        tables=TABLES, registry=registry, root_event_id="ROOT",root_key_columns=("id",),
        require_approval=False, deployment_profile=DeploymentProfile("isolated_synthetic"))

def write(out, records):
    ent.atomic_text(out/"trials.json",json.dumps(records,indent=2,default=str))
    fields=["scenario","members","faults","trial","variant","status","elapsed_seconds","passed","error"]
    import io
    buf=io.StringIO(); w=csv.DictWriter(buf,fieldnames=fields,extrasaction="ignore")
    w.writeheader(); w.writerows(records)
    ent.atomic_text(out/"trials.csv",buf.getvalue())
    grouped=[]
    for key in sorted({(r["members"],r["faults"],r["variant"]) for r in records if r["scenario"]=="profile"}):
        rr=[r for r in records if r["scenario"]=="profile" and (r["members"],r["faults"],r["variant"])==key]
        elapsed=[r["elapsed_seconds"] for r in rr if r["passed"]]
        labels=sorted({l for r in rr for l in r.get("profile",{})})
        grouped.append(dict(members=key[0],faults=key[1],variant=key[2],trials=len(rr),passed=sum(r["passed"] for r in rr),
                            median_seconds=statistics.median(elapsed) if elapsed else None,
                            stage_medians_seconds={l:statistics.median([r["profile"][l]["seconds"] for r in rr if l in r.get("profile",{})]) for l in labels}))
    ent.atomic_text(out/"profile_summary.json",json.dumps(grouped,indent=2))

def summary_figure(out):
    from xml.sax.saxutils import escape
    rows=json.loads((out/"profile_summary.json").read_text())
    rows=[r for r in rows if r["median_seconds"] is not None]
    maximum=max([r["median_seconds"] for r in rows] or [1]) or 1
    height=80+32*len(rows)
    svg=[f'<svg xmlns="http://www.w3.org/2000/svg" width="900" height="{height}"><rect width="100%" height="100%" fill="white"/>',
         '<text x="15" y="24" font-family="Arial" font-size="18">Paired recovery wall time — median seconds</text>']
    for i,r in enumerate(rows):
        y=50+32*i; value=r["median_seconds"]; width=410*value/maximum
        label=f'{r["members"]:,} members / {r["faults"]} faults / {r["variant"]}'
        svg.append(f'<text x="15" y="{y+14}" font-family="Arial" font-size="12">{escape(label)}</text><rect x="355" y="{y}" width="{width:.2f}" height="19" fill="#2671a6"/><text x="{365+width:.2f}" y="{y+14}" font-family="Arial" font-size="12">{value:.2f}</text>')
    svg.append("</svg>")
    ent.atomic_text(out/"profile_median.svg","\n".join(svg))

def expected_actions(detail):
    return detail.get("executed_events")==["ROOT","DEP_1","DEP_2","DEP_3"]

def profile_case(sp,db,n,k,lo,hi,registry,root_time,variant):
    before=ent.versions(sp,db)
    start=perf_counter()
    with profile_recovery(compact=variant=="compact") as stats:
        timed_registry=RuleRegistry()
        def measured(label, fn):
            def wrapped(*args, **kwargs):
                started=perf_counter()
                try:
                    return fn(*args, **kwargs)
                finally:
                    stats[label]["calls"]+=1
                    stats[label]["seconds"]+=perf_counter()-started
            return wrapped
        for rule in registry.ids():
            timed_registry.register(rule,measured("recompute:"+rule,registry.get(rule)))
            timed_registry.register_validator(rule,measured("validate:"+rule,registry.get_validator(rule)))
        detail=recover(sp,db,root_time,timed_registry,k)
    elapsed=perf_counter()-start
    oracle=ent.full_oracle(sp,db,n)
    after=ent.versions(sp,db)
    commits=ent.inspect_commits(sp,db,before,after)
    exact=(expected_actions(detail) and
           {x["table_name"]:set(x["write_set"]) for x in detail.get("actions",[])}==
           {t:{f"{t}:{i}" for i in range(lo,hi)} for t in MUTABLE})
    footprint=all(after[t]-before[t]==(1 if t in MUTABLE else 0) for t in TABLES)
    logical=sum(int(c["operationMetrics"].get("numTargetRowsUpdated",0)) for v in commits.values() for c in v)
    passed=detail["status"]=="PASS" and oracle["oracle_match"] and exact and footprint and logical==4*k
    return dict(status=detail["status"],elapsed_seconds=elapsed,profile=dict(stats),oracle=oracle,
                actions_exact=exact,footprint_exact=footprint,logical_updated_rows=logical,
                commits=commits,framework_report=detail,passed=passed)

def late_case(sp,db,n,k,root_time,registry):
    # Real late-arriving business input for an unaffected member. The formula oracle
    # independently accounts for exactly one extra order line of amount 11.
    late=n-2
    note=n-3
    raw=n*ORDER_FANOUT
    ent.sql(sp,f"UPDATE {db}.members SET note='SECOND' WHERE id={note}",
            ent.md("VALID2","business",[f"members:{note}"],[f"members:{note}"],"note"))
    ent.sql(sp,f"INSERT INTO {db}.order_lines VALUES ({raw},{late},4,11)",
            ent.md("LATE","business",[],[f"order_lines:{raw}"],"ingest"))
    for name,reads in [
        ("order_totals",[f"members:{late}",f"order_lines:{raw}"]),
        ("summary",[f"order_totals:{late}",f"payment_totals:{late}"])]:
        with ent.recovery_commit_metadata(sp,ent.md("LATE_"+name,"business",reads,[f"{name}:{late}"],"late_recompute")):
            ent.recompute(sp,db,name,(late,late+1))
    before=ent.versions(sp,db)
    start=perf_counter(); detail=recover(sp,db,root_time,registry,k); elapsed=perf_counter()-start
    after=ent.versions(sp,db)
    checks={}
    for t in TABLES:
        if t=="order_lines":
            bad=f"(id<{raw} AND (id<0 OR member_id<>id DIV 4 OR line_no<>pmod(id,4) OR amount<>pmod(member_id,31)+line_no+1)) OR (id={raw} AND (member_id<>{late} OR line_no<>4 OR amount<>11)) OR id>{raw}"
            count=raw+1
        elif t=="payment_lines":
            bad="id<0 OR id>="+str(n*3)+" OR member_id<>id DIV 3 OR line_no<>pmod(id,3) OR amount<>pmod(member_id,17)+line_no+2"
            count=n*3
        else:
            col="score" if t=="members" else "value"
            expectation=expected_sql(t)
            if t in ("order_totals","summary"):
                expectation+=f" + CASE WHEN id={late} THEN 11*(1+pmod(id,97)) ELSE 0 END"
            bad=f"id<0 OR id>={n} OR NOT ({col} <=> ({expectation}))"
            if t=="members":
                bad+=f" OR NOT (note <=> CASE WHEN id={n-1} THEN 'LEGIT' WHEN id={note} THEN 'SECOND' ELSE 'BASE' END)"
            count=n
        row=sp.sql(f"SELECT count(*) n,count(DISTINCT id) d,count_if({bad}) bad FROM {db}.{t}").first()
        checks[t]=row["n"]==count and row["d"]==count and row["bad"]==0
    checks["only_expected_recovery_commits"]=all(after[t]-before[t]==(1 if t in MUTABLE else 0) for t in TABLES)
    checks["exact_actions"]=expected_actions(detail)
    return dict(status=detail["status"],elapsed_seconds=elapsed,checks=checks,framework_report=detail,passed=detail["status"]=="PASS" and all(checks.values()))

def negative_case(sp,db,n,k,lo,root_time,registry,scenario):
    m=f"{db}.members"; independent=n-2
    if scenario=="missing_lineage":
        ent.sql(sp,f"UPDATE {m} SET note='UNTRACKED' WHERE id={independent}")
    elif scenario=="same_cell":
        ent.sql(sp,f"UPDATE {m} SET score=score+1 WHERE id={lo}",ent.md("OVERLAP","business",[f"members:{lo}"],[f"members:{lo}"],"overlap"))
        ent.sql(sp,f"UPDATE {m} SET score=score-1 WHERE id={lo}",ent.md("OVERLAP2","business",[f"members:{lo}"],[f"members:{lo}"],"overlap"))
    before=ent.versions(sp,db)
    start=perf_counter()
    if scenario=="interleaved_writer":
        original=framework.execute_causal_plan
        def inject(*args,**kwargs):
            second=sp.newSession()
            ent.sql(second,f"UPDATE {m} SET note='EXTERNAL' WHERE id={independent}",
                    ent.md("EXTERNAL","business",[f"members:{independent}"],[f"members:{independent}"],"note"))
            return original(*args,**kwargs)
        with patch.object(framework,"execute_causal_plan",inject):
            detail=recover(sp,db,root_time,registry,k)
    elif scenario=="validation_failure":
        registry.register_validator("rule_payment_totals",lambda session, action: False)
        detail=recover(sp,db,root_time,registry,k)
    else:
        detail=recover(sp,db,root_time,registry,k)
    after=ent.versions(sp,db)
    elapsed=perf_counter()-start
    if scenario=="interleaved_writer":
        checks={"external_commit_only":all(after[t]-before[t]==(1 if t=="members" else 0) for t in TABLES),
                "no_recovery_actions":not detail.get("executed_events"),
                "drift_reason":"drift" in str(detail.get("error","")).lower()}
        expected="ABSTAIN"
    elif scenario=="validation_failure":
        checks={"partial_actions":detail.get("executed_events")==["ROOT","DEP_1"],
                "summary_untouched":after["summary"]==before["summary"],
                "commits_exact":all(after[t]-before[t]==(1 if t in ("members","order_totals","payment_totals") else 0) for t in TABLES)}
        expected="PARTIAL_OR_UNKNOWN"
    else:
        checks={"no_mutation":after==before}
        if scenario=="same_cell":
            checks["historical_conflict_reason"]="same-cell conflict" in str(detail.get("error","")).lower()
        expected="ABSTAIN"
    return dict(status=detail["status"],elapsed_seconds=elapsed,checks=checks,framework_report=detail,
                passed=detail["status"]==expected and all(checks.values()))

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--profile",choices=["quick","standard"],default="standard")
    p.add_argument("--stage",choices=["profile","safety"],required=True)
    p.add_argument("--out",required=True)
    p.add_argument("--min-free-gib",type=int,default=25)
    a=p.parse_args()
    if a.min_free_gib<1: p.error("min-free-gib must be positive")
    out=Path(a.out).resolve(); out.mkdir(parents=True,exist_ok=False)
    records=[]
    if a.stage=="profile":
        sizes=[10000] if a.profile=="quick" else [100000,1000000]
        faults=[10] if a.profile=="quick" else [10,500]
        trials=1 if a.profile=="quick" else 3
        jobs=[]
        for n in sizes:
            for k in faults:
                for trial in range(1,trials+1):
                    rng=random.Random(20270103+n*1009+k*37+trial)
                    lo=rng.randrange(0,n-k-4)
                    variants=["reference","compact"]; rng.shuffle(variants)
                    jobs.extend(("profile",n,k,trial,v,lo) for v in variants)
    else:
        jobs=[(scenario,1000,10,1,"reference",100) for scenario in
              ("late_valid_updates","missing_lineage","same_cell","interleaved_writer","validation_failure")]
    ent.atomic_text(out/"design.json",json.dumps({"profile":a.profile,"stage":a.stage,"jobs":jobs,
        "timings":"Inclusive stages overlap; do not sum. Recovery wall clock excludes setup and final oracle.",
        "scope":"local Spark, synthetic tables; interleaving is deterministic, not simultaneous load; no global atomicity."},indent=2))
    with TemporaryDirectory(prefix="warehouse_",dir=out) as tmp:
        sp=configure_spark_with_delta_pip(SparkSession.builder.master("local[4]").appName("DeltaAdvanced")
            .config("spark.sql.catalogImplementation","in-memory")
            .config("spark.sql.warehouse.dir",Path(tmp).as_uri())
            .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.shuffle.partitions","4").config("spark.ui.enabled","false")
            .config("spark.ui.showConsoleProgress","false")).getOrCreate()
        try:
            sp.sparkContext.setLogLevel("WARN")
            for scenario,n,k,trial,variant,lo in jobs:
                if shutil.disk_usage(tmp).free<a.min_free_gib*1024**3: raise RuntimeError("Free-space safety gate")
                db="advanced_"+uuid4().hex[:12]
                rec=dict(scenario=scenario,members=n,faults=k,trial=trial,variant=variant,fault_start=lo,passed=False)
                print("ADVANCED",scenario,n,k,trial,variant,flush=True)
                try:
                    initial,root_time,registry=ent.setup(sp,db,n,lo,lo+k)
                    if scenario=="profile": rec.update(profile_case(sp,db,n,k,lo,lo+k,registry,root_time,variant))
                    elif scenario=="late_valid_updates": rec.update(late_case(sp,db,n,k,root_time,registry))
                    else: rec.update(negative_case(sp,db,n,k,lo,root_time,registry,scenario))
                except Exception as exc:
                    rec.update(error=str(exc),traceback=traceback.format_exc())
                finally:
                    records.append(rec); write(out,records)
                    ent.sql(sp,f"DROP DATABASE IF EXISTS {db} CASCADE"); sp.catalog.clearCache()
                if not rec["passed"]: raise RuntimeError(f"Unexpected outcome: {scenario}; inspect {out}/trials.json")
        finally: sp.stop()
    summary_figure(out)
    print(f"Advanced {a.stage}: {len(records)} expected outcomes",flush=True)

if __name__=="__main__":
    main()
