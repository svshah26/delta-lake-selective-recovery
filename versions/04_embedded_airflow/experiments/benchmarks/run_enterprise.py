"""Six-table branching recovery benchmark. All namespaces are synthetic."""
import argparse
import csv
import json
import random
import shutil
import statistics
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
from src.safety.deployment import DeploymentProfile, snapshot_versions
from enterprise_model import (ORDER_FANOUT, PAYMENT_FANOUT, FAULT_DELTA, TABLES, MUTABLE,
                              METHODS, expected_sql, entities, dependencies, total_records,
                              check_design, outcome_ok)


def sql(sp, query, meta=None):
    with recovery_commit_metadata(sp, meta):
        return sp.sql(query).collect()


def md(event, actor, reads, writes, rule):
    return (f"event_id={event};deployment_id=ENT_001;actor={actor};"
            f"lineage_status=complete;read_set={','.join(reads)};"
            f"write_set={','.join(writes)};rule={rule}")


def table(db, name):
    return f"{db}.{name}"


def quote_db(db):
    return f"`{db}`"


def predicate(alias, key, bounds):
    if bounds is None:
        return ""
    lo, hi = bounds
    return f"{alias}.{key} >= {lo} AND {alias}.{key} < {hi}"


def query(db, name, bounds=None):
    m = table(db, "members")
    if name in ("order_totals", "payment_totals"):
        is_order = name == "order_totals"
        facts = table(db, "order_lines" if is_order else "payment_lines")
        factor = "m.score" if is_order else "(m.score + 1)"
        filters = [predicate("m", "id", bounds), predicate("f", "member_id", bounds)]
        where = " WHERE " + " AND ".join(filters) if bounds else ""
        return (f"SELECT m.id AS id, CAST(SUM(f.amount * {factor}) AS BIGINT) AS value "
                f"FROM {m} m JOIN {facts} f ON m.id=f.member_id{where} GROUP BY m.id")
    if name == "summary":
        o, p = table(db, "order_totals"), table(db, "payment_totals")
        where = " WHERE " + " AND ".join([predicate("o", "id", bounds), predicate("p", "id", bounds)]) if bounds else ""
        return (f"SELECT o.id AS id, CAST(o.value+p.value AS BIGINT) AS value "
                f"FROM {o} o JOIN {p} p ON o.id=p.id{where}")
    raise ValueError(name)


def create(sp, db, name, select):
    sql(sp, f"CREATE TABLE {table(db,name)} USING DELTA "
            f"TBLPROPERTIES (delta.enableChangeDataFeed=true) AS {select}")


def member_select(n, legit):
    note = f"CASE WHEN id={n-1} THEN 'LEGIT' ELSE 'BASE' END" if legit else "'BASE'"
    return f"SELECT id, CAST(1+pmod(id,97) AS BIGINT) AS score, {note} AS note FROM range({n})"


def facts_select(n, fanout, mod, offset):
    return (f"SELECT id, member_id, CAST(line_no AS BIGINT) AS line_no, "
            f"CAST(pmod(member_id,{mod})+line_no+{offset} AS BIGINT) AS amount FROM "
            f"(SELECT id, CAST(id DIV {fanout} AS BIGINT) AS member_id, pmod(id,{fanout}) AS line_no "
            f"FROM range({n*fanout})) q")


def recompute(sp, db, name, bounds):
    target = table(db, name)
    source = query(db, name, bounds)
    if bounds is None:
        sql(sp, f"INSERT OVERWRITE TABLE {target} {source}")
    else:
        lo, hi = bounds
        # Explicit target interval aids pruning; source is independently bounded.
        sql(sp, f"MERGE INTO {target} t USING ({source}) s "
                f"ON t.id=s.id AND t.id >= {lo} AND t.id < {hi} "
                "WHEN MATCHED THEN UPDATE SET t.value=s.value")


def validate_part(sp, db, name, lo, hi, corrupt=False):
    col = "score" if name == "members" else "value"
    expected = expected_sql(name, corrupt, lo, hi)
    row = sp.sql(f"SELECT count(*) n, count(DISTINCT id) distinct_n, "
                 f"count_if(NOT ({col} <=> {expected})) bad FROM {table(db,name)} "
                 f"WHERE id >= {lo} AND id < {hi}").first()
    return row["n"] == hi-lo and row["distinct_n"] == hi-lo and row["bad"] == 0


def versions(sp, db):
    return {t: int(DeltaTable.forName(sp, table(db,t)).history(1).first()["version"]) for t in TABLES}


def setup(sp, db, n, lo, hi):
    sql(sp, f"CREATE DATABASE {quote_db(db)}")
    create(sp, db, "members", member_select(n, False))
    create(sp, db, "order_lines", facts_select(n, ORDER_FANOUT, 31, 1))
    create(sp, db, "payment_lines", facts_select(n, PAYMENT_FANOUT, 17, 2))
    for t in MUTABLE[1:]:
        create(sp, db, t, query(db, t))
    initial = versions(sp, db)
    keys = entities("members", lo, hi)
    m = table(db, "members")
    sql(sp, f"UPDATE {m} SET score=score+{FAULT_DELTA} WHERE id >= {lo} AND id < {hi}",
        md("ROOT", "pipeline", keys, keys, "fault_score"))
    root_time = DeltaTable.forName(sp, m).history(1).first()["timestamp"]
    sql(sp, f"UPDATE {m} SET note='LEGIT' WHERE id={n-1}",
        md("LEGIT", "business", [f"members:{n-1}"], [f"members:{n-1}"], "legitimate_note"))
    registry = RuleRegistry()
    for i, name in enumerate(MUTABLE[1:], 1):
        rule = f"rule_{name}"
        def fn(session, target=name):
            recompute(session, db, target, (lo, hi))
        def validator(session, action, target=name):
            return validate_part(session, db, target, lo, hi)
        with recovery_commit_metadata(sp, md(f"DEP_{i}", "application",
                    dependencies(name, lo, hi), entities(name, lo, hi), rule)):
            fn(sp)
        registry.register(rule, fn)
        registry.register_validator(rule, validator)
    if not all(validate_part(sp, db, t, lo, hi, True) for t in MUTABLE):
        raise RuntimeError("Fault injection did not match independently derived corrupt values")
    if sp.sql(f"SELECT count(*) FROM {m} WHERE id={n-1} AND note='LEGIT'").first()[0] != 1:
        raise RuntimeError("Legitimate update injection failed")
    return initial, root_time, registry


def full_oracle(sp, db, n):
    details = {}
    for name in TABLES:
        if name in ("order_lines", "payment_lines"):
            fanout, mod, offset = (ORDER_FANOUT, 31, 1) if name == "order_lines" else (PAYMENT_FANOUT, 17, 2)
            count = n*fanout
            bad = (f"NOT (member_id <=> CAST(id DIV {fanout} AS BIGINT)) OR "
                   f"NOT (line_no <=> pmod(id,{fanout})) OR "
                   f"NOT (amount <=> (pmod(CAST(id DIV {fanout} AS BIGINT),{mod})+pmod(id,{fanout})+{offset}))")
        else:
            count = n
            col = "score" if name == "members" else "value"
            bad = f"NOT ({col} <=> {expected_sql(name)})"
            if name == "members":
                bad += f" OR NOT (note <=> CASE WHEN id={n-1} THEN 'LEGIT' ELSE 'BASE' END)"
        row = sp.sql(f"SELECT count(*) n, count(DISTINCT id) distinct_n, "
                     f"count_if(id IS NULL OR id < 0 OR id >= {count} OR {bad}) bad "
                     f"FROM {table(db,name)}").first()
        details[name] = {**row.asDict(), "expected_n": count}
    cardinality = all(x["n"] == x["expected_n"] and x["distinct_n"] == x["expected_n"] for x in details.values())
    bad = sum(x["bad"] for x in details.values())
    legit = sp.sql(f"SELECT count(*) FROM {table(db,'members')} WHERE id={n-1} AND note='LEGIT'").first()[0] == 1
    return dict(incorrect_rows=bad, cardinality_ok=cardinality,
                legitimate_update_preserved=legit, oracle_match=cardinality and bad==0,
                oracle_details=details)


def inspect_commits(sp, db, before, after):
    result = {}
    for t in TABLES:
        if after[t] < before[t]:
            raise RuntimeError("Table history regressed")
        if after[t] == before[t]:
            result[t] = []
            continue
        rows = (DeltaTable.forName(sp, table(db,t)).history(after[t]-before[t]+1)
                .select("version","operation","operationMetrics","userMetadata").collect())
        result[t] = [r.asDict(recursive=True) for r in rows if r["version"] > before[t]]
    return result


def recovery(sp, db, n, lo, hi, method, initial, root_time, registry, check_isolation=False):
    m = table(db,"members")
    params = dict(database=db, starting_table="members", estimated_fault_time=root_time,
                  tables=TABLES, registry=registry, root_event_id="ROOT", root_key_columns=("id",),
                  require_approval=False)
    framework = SelectiveRecoveryFramework(sp, max_changed_rows=hi-lo)
    isolation = {}
    if check_isolation and method == "selective":
        before = snapshot_versions(sp, db, TABLES)
        for label, profile in [
            ("unknown_isolation_abstains", DeploymentProfile()),
            ("unimplemented_atomic_mode_abstains", DeploymentProfile("isolated_synthetic","available"))
        ]:
            result = framework.causal_recover(**params, deployment_profile=profile)
            isolation[label] = result["status"] == "ABSTAIN" and snapshot_versions(sp, db, TABLES) == before
        if not all(isolation.values()):
            raise RuntimeError("Deployment gate validation failed")
    start=perf_counter()
    detail = {}
    status="COMPLETED"
    if method in ("native_restore", "native_restore_replay"):
        for t in MUTABLE:
            DeltaTable.forName(sp,table(db,t)).restoreToVersion(initial[t]).collect()
        if method == "native_restore_replay":
            sql(sp, f"UPDATE {m} SET note='LEGIT' WHERE id={n-1}")
    elif method == "full_rebuild":
        sql(sp, f"INSERT OVERWRITE TABLE {m} {member_select(n, True)}")
        for t in MUTABLE[1:]:
            recompute(sp, db, t, None)
    elif method == "keyed_repair":
        sql(sp, f"UPDATE {m} SET score=1+pmod(id,97) WHERE id >= {lo} AND id < {hi}")
        for t in MUTABLE[1:]:
            recompute(sp, db, t, (lo, hi))
    elif method == "selective":
        detail = framework.causal_recover(**params, deployment_profile=DeploymentProfile("isolated_synthetic"))
        status = detail["status"]
    else:
        raise ValueError(method)
    return perf_counter()-start, status, detail, isolation


FIELDS = ["catalog","members","total_rows","fault_rows","fault_fraction","trial","seed","execution_order",
          "method","recovery_seconds","framework_status","incorrect_rows","legitimate_update_preserved",
          "oracle_match","cardinality_ok","expected_outcome","setup_seconds","validation_seconds",
          "recovery_plus_validation_seconds","recovery_commits","static_inputs_unchanged","expected_commit_footprint","planned_scope_exact"]


def atomic_text(path, content):
    temp = path.with_suffix(path.suffix+".tmp")
    temp.write_text(content)
    temp.replace(path)


def write_results(out, records):
    atomic_text(out/"trials.json", json.dumps(records,indent=2,default=str))
    import io
    buf=io.StringIO()
    writer=csv.DictWriter(buf,fieldnames=FIELDS,extrasaction="ignore")
    writer.writeheader(); writer.writerows(records)
    atomic_text(out/"trials.csv",buf.getvalue())
    grouped = []
    for keys in sorted({(r["catalog"], r["members"], r["fault_rows"]) for r in records}):
        for method in METHODS:
            rows=[r for r in records if (r["catalog"],r["members"],r["fault_rows"])==keys and r["method"]==method]
            if not rows:
                continue
            times=[r["recovery_seconds"] for r in rows if r.get("expected_outcome") and "recovery_seconds" in r]
            grouped.append(dict(catalog=keys[0],members=keys[1],fault_rows=keys[2],method=method,trials=len(rows),
                expected_outcomes=sum(bool(r.get("expected_outcome")) for r in rows),
                oracle_matches=sum(bool(r.get("oracle_match")) for r in rows),
                median_seconds=statistics.median(times) if times else None,
                min_seconds=min(times) if times else None,max_seconds=max(times) if times else None,
                sample_stdev_seconds=statistics.stdev(times) if len(times)>1 else None,
                median_recovery_plus_validation_seconds=statistics.median([r["recovery_plus_validation_seconds"] for r in rows if r.get("expected_outcome") and "recovery_plus_validation_seconds" in r]) if times else None))
    atomic_text(out/"summary.json",json.dumps(grouped,indent=2))
    if grouped:
        buf=io.StringIO(); w=csv.DictWriter(buf,fieldnames=list(grouped[0]))
        w.writeheader();w.writerows(grouped);atomic_text(out/"summary.csv",buf.getvalue())
    rows=[r for r in grouped if r["median_seconds"] is not None]
    maxval=max([r["median_seconds"] for r in rows] or [1]) or 1
    h=max(150,85+32*len(rows))
    colors={"native_restore":"#94a3b8","native_restore_replay":"#64748b","full_rebuild":"#d97706","keyed_repair":"#2563eb","selective":"#087f5b"}
    parts=[f'<svg xmlns="http://www.w3.org/2000/svg" width="1100" height="{h}" viewBox="0 0 1100 {h}">',
           '<rect width="100%" height="100%" fill="white"/>',
           '<g font-family="Arial" fill="#172033">',
           '<text x="20" y="28" font-size="20" font-weight="bold">Median recovery wall time (seconds)</text>',
           '<text x="20" y="50" font-size="13">Native restore without replay is intentionally not correctness-equivalent.</text>']
    for i,r in enumerate(rows):
        y=67+i*32; v=r["median_seconds"]; bar=530*v/maxval
        label=f'{r["members"]:,} members | {r["fault_rows"]} faults | {r["method"]} | oracle {r["oracle_matches"]}/{r["trials"]}'
        parts.extend([f'<text x="20" y="{y+14}" font-size="12">{escape(label)}</text>',
                      f'<rect x="465" y="{y}" width="{bar:.2f}" height="18" fill="{colors[r["method"]]}"/>',
                      f'<text x="{475+bar:.2f}" y="{y+14}" font-size="12">{v:.3f}</text>'])
    parts.append("</g></svg>")
    atomic_text(out/"recovery_median.svg","\n".join(parts))


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--sizes",default="100000,1000000")
    parser.add_argument("--faults",default="10,100,500")
    parser.add_argument("--trials",type=int,default=3)
    parser.add_argument("--seed",type=int,default=20270102)
    parser.add_argument("--min-free-gib",type=int,default=25)
    parser.add_argument("--catalog",choices=["in-memory","hive"],default="in-memory")
    parser.add_argument("--check-isolation",action="store_true")
    parser.add_argument("--out",required=True)
    a=parser.parse_args()
    sizes=[int(x) for x in a.sizes.split(",")]
    faults=[int(x) for x in a.faults.split(",")]
    if a.trials<1 or a.min_free_gib<1 or len(set(sizes))!=len(sizes) or len(set(faults))!=len(faults):
        parser.error("Invalid or duplicate run parameters")
    for n in sizes:
        for k in faults:
            check_design(n,k)
    out=Path(a.out).resolve()
    out.mkdir(parents=True,exist_ok=False)
    records=[]
    with TemporaryDirectory(prefix="warehouse_",dir=out) as tmp:
        builder=(SparkSession.builder.appName("DeltaEnterpriseBenchmark").master("local[4]")
             .config("spark.sql.catalogImplementation",a.catalog)
             .config("spark.sql.warehouse.dir",Path(tmp).as_uri())
             .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.shuffle.partitions","4")
             .config("spark.ui.enabled","false")
             .config("spark.ui.showConsoleProgress","false"))
        if a.catalog=="hive":
            derby=str(out/"embedded_metastore")
            builder=(builder.config("spark.hadoop.javax.jdo.option.ConnectionURL",f"jdbc:derby:{derby};create=true")
                      .config("spark.hadoop.hive.metastore.uris","").enableHiveSupport())
        sp=configure_spark_with_delta_pip(builder).getOrCreate()
        try:
            sp.sparkContext.setLogLevel("WARN")
            actual_catalog=sp.conf.get("spark.sql.catalogImplementation")
            if actual_catalog!=a.catalog:
                raise RuntimeError(f"Requested catalog {a.catalog} but detected {actual_catalog}")
            atomic_text(out/"design.json",json.dumps({**vars(a),"timestamp_utc":datetime.now(timezone.utc).isoformat(),
                "master":sp.sparkContext.master,"spark_version":sp.version,"actual_catalog":actual_catalog,
                "table_count":6,"order_fanout":ORDER_FANOUT,"payment_fanout":PAYMENT_FANOUT,
                "timing":"Recovery wall time excludes setup, shared final oracle and commit-metrics inspection; framework includes internal safety work.",
                "order":"Seeded permutation per trial; one fresh synthetic namespace per method.",
                "baseline_information":"Restore+replay knows legitimate event; full rebuild has clean member seed and legitimate event; keyed repair additionally knows fault keys; selective uses CDF and supplied incident metadata.",
                "scope":"Local Spark only; Hive is a separate catalog setting, not a distributed platform."},indent=2))
            for n in sizes:
                for k in faults:
                    for trial in range(1,a.trials+1):
                        seed=a.seed+n*1009+k*37+trial
                        rng=random.Random(seed)
                        lo=rng.randrange(0,n-k); hi=lo+k
                        methods=list(METHODS); rng.shuffle(methods)
                        for order,method in enumerate(methods,1):
                            if shutil.disk_usage(tmp).free<a.min_free_gib*1024**3:
                                raise RuntimeError("Free-space safety gate reached")
                            db="enterprise_"+uuid4().hex[:12]
                            r=dict(catalog=actual_catalog,members=n,total_rows=total_records(n),
                                   fault_rows=k,fault_fraction=k/n,trial=trial,seed=seed,
                                   execution_order=order,method=method,fault_start=lo)
                            print(f"ENTERPRISE {actual_catalog} members={n} faults={k} trial={trial} method={method}",flush=True)
                            try:
                                start=perf_counter()
                                initial,root_time,registry=setup(sp,db,n,lo,hi)
                                before=versions(sp,db)
                                r["setup_seconds"]=perf_counter()-start
                                elapsed,status,detail,isolation=recovery(sp,db,n,lo,hi,method,initial,root_time,registry,a.check_isolation)
                                r.update(recovery_seconds=elapsed,framework_status=status,framework_report=detail,
                                         deployment_gate_checks=isolation)
                                start=perf_counter()
                                oracle=full_oracle(sp,db,n)
                                r.update(oracle,validation_seconds=perf_counter()-start)
                                r["recovery_plus_validation_seconds"]=elapsed+r["validation_seconds"]
                                after=versions(sp,db)
                                commits=inspect_commits(sp,db,before,after)
                                static_ok=all(after[t]==before[t] for t in TABLES if t not in MUTABLE)
                                expected_counts={t: (2 if method=="native_restore_replay" and t=="members" else 1) if t in MUTABLE else 0 for t in TABLES}
                                footprint=all(after[t]-before[t]==expected_counts[t] and len(commits[t])==expected_counts[t] for t in TABLES)
                                exact=True
                                if method=="selective":
                                    actions=detail.get("actions",[])
                                    bytable={x["table_name"]:set(x["write_set"]) for x in actions}
                                    exact=(len(actions)==4 and bytable=={t:set(entities(t,lo,hi)) for t in MUTABLE}
                                           and detail.get("executed_events")==["ROOT","DEP_1","DEP_2","DEP_3"])
                                r.update(versions_before=before,versions_after=after,commit_evidence=commits,
                                         recovery_commits=sum(len(x) for x in commits.values()),static_inputs_unchanged=static_ok,
                                         expected_commit_footprint=footprint,planned_scope_exact=exact)
                                r["expected_outcome"]=outcome_ok(method,status,oracle,static_ok and footprint,exact)
                            except Exception as exc:
                                r.update(expected_outcome=False,error=str(exc),traceback=traceback.format_exc())
                            finally:
                                records.append(r); write_results(out,records)
                                try:
                                    sql(sp,f"DROP DATABASE IF EXISTS {quote_db(db)} CASCADE")
                                    sp.catalog.clearCache()
                                except Exception as exc:
                                    print(f"Cleanup failure: {exc}",flush=True)
                                    raise
                            if not r["expected_outcome"]:
                                raise RuntimeError(f"Unexpected outcome for {db}: {r.get('error', r.get('framework_status'))}; see trials.json")
        finally:
            sp.stop()
    print(f"Enterprise completed: {len(records)} trials in {out}",flush=True)

if __name__=="__main__":
    main()
