"""Actual Delta workloads in individual Airflow BashOperator processes."""
import argparse
import json
import os
import shutil
import re
from urllib.parse import urlsplit, unquote
from pathlib import Path
from datetime import datetime
from time import perf_counter
from unittest.mock import patch

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession, functions as F, Window
from src.framework import framework
from src.safety.deployment import DeploymentProfile, snapshot_versions
from src.recovery.rule_registry import RuleRegistry
from src.recovery.provenance import recovery_commit_metadata
from experiments.final.model import TABLES,DERIVED,DEPS,FAULT_DELTA,TASKS,entities,fault_ids,parallel_snapshot

DB=os.environ["DELTA_EXTERNAL_DB"]
if not re.fullmatch(r"delta_research_[a-z0-9_]+",DB):
    raise ValueError("Refusing an unscoped catalog namespace")
if len(DB)>100:
    raise ValueError("Namespace too long")

def expected_location(run):
    return (run/"warehouse"/DB).resolve()

def verify_catalog(spark,run,task):
    cfg=spark._jvm.org.apache.hadoop.hive.conf.HiveConf()
    uri=cfg.get("javax.jdo.option.ConnectionURL") or ""
    url=urlsplit(uri.removeprefix("jdbc:"))
    expected=("postgresql",os.environ["DELTA_HIVE_HOST"],int(os.environ["DELTA_HIVE_PORT"]),"/"+os.environ["DELTA_HIVE_DATABASE"])
    if (url.scheme,url.hostname,url.port,url.path)!=expected:
        raise RuntimeError("External PostgreSQL metastore configuration not verified")
    # Avoid exporting the JDBC string, username, password, or arbitrary config.
    if spark.conf.get("spark.sql.catalogImplementation")!="hive":
        raise RuntimeError("Unexpected catalog implementation")
    exists=spark.catalog.databaseExists(DB)
    if task=="ingest":
        if exists:
            raise RuntimeError("Refusing to use existing catalog namespace")
    else:
        if not exists:
            raise RuntimeError("Expected isolated catalog namespace is missing")
        location=spark.catalog.getDatabase(DB).locationUri
        parsed=urlsplit(location)
        if parsed.scheme!="file" or parsed.netloc not in ("","localhost") or Path(unquote(parsed.path)).resolve()!=expected_location(run):
            raise RuntimeError("Catalog namespace location differs from dedicated run")
    return {"postgresql_metastore_configuration_verified":True,"catalog":"hive",
            "metastore_backend":"PostgreSQL","metastore_host":url.hostname,
            "metastore_database":url.path.lstrip("/"),"namespace":DB,
            "namespace_existed_before_task":exists,
            "warehouse_location":expected_location(run).as_uri(),
            "spark_version":spark.version,"master":spark.sparkContext.master}

def q(t): return f"{DB}.{t}"
def atom(path,data):
    p=Path(path); tmp=p.with_suffix(p.suffix+".tmp")
    tmp.write_text(json.dumps(data,indent=2,default=str));tmp.replace(p)
def sql(sp,query,meta=None):
    with recovery_commit_metadata(sp,meta): return sp.sql(query).collect()
def md(event,actor,reads,writes,rule):
    return f"event_id={event};deployment_id=RESEARCH_DAG;actor={actor};lineage_status=complete;read_set={','.join(reads)};write_set={','.join(writes)};rule={rule}"
def version(sp,t): return int(DeltaTable.forName(sp,q(t)).history(1).first()["version"])
def versions(sp): return {t:version(sp,t) for t in TABLES}
def selection(t,ids=None):
    m=q("trips");f=q("fare_calc");p=q("tip_calc");r=q("reconciliation");a=q("quality")
    query={
        "fare_calc":f"SELECT x.id, CAST(x.fare_cents+pmod(x.zone,7)*10 AS BIGINT) value FROM {m} x",
        "tip_calc":f"SELECT x.id, CAST(x.tip_cents+x.fare_cents DIV 10 AS BIGINT) value FROM {m} x",
        "reconciliation":f"SELECT x.id, CAST(x.value+y.value AS BIGINT) value FROM {f} x JOIN {p} y ON x.id=y.id",
        "quality":f"SELECT x.id, CAST(x.value+y.distance_milli AS BIGINT) value FROM {r} x JOIN {m} y ON x.id=y.id",
        "report":f"SELECT x.id, CAST(2*x.value+y.value AS BIGINT) value FROM {r} x JOIN {a} y ON x.id=y.id",
    }[t]
    if ids is not None: query+=" WHERE x.id IN ("+",".join(map(str,ids))+")"
    return query
def create(sp,t,query):
    sql(sp,f"CREATE TABLE {q(t)} USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed=true) AS {query}")
def merge(sp,t,ids,meta=None):
    src=selection(t,ids)
    sql(sp,f"MERGE INTO {q(t)} t USING ({src}) s ON t.id=s.id WHEN MATCHED THEN UPDATE SET t.value=s.value",meta)
def meta_for(t,ids,prefix,actor):
    return md(prefix+t,actor,[e for source in DEPS[t] for e in entities(source,ids)],entities(t,ids),"rule_"+t)
def read_seed(sp,run): return sp.read.parquet(str(run/"seed"))
def ingest(sp,run,n,source):
    raw=sp.read.parquet(source)
    names={x.lower():x for x in raw.columns}
    need=["fare_amount","tip_amount","pulocationid","trip_distance","tpep_pickup_datetime","tpep_dropoff_datetime","dolocationid"]
    if not all(x in names for x in need): raise ValueError("Source must be yellow taxi parquet with required columns")
    c=lambda name:F.col(names[name])
    base=raw.select(c("tpep_pickup_datetime").alias("pickup"),c("tpep_dropoff_datetime").alias("dropoff"),
        c("pulocationid").cast("long").alias("zone"),c("dolocationid").cast("long").alias("dropzone"),
        F.round(c("fare_amount")*100).cast("long").alias("fare_cents"),
        F.round(c("tip_amount")*100).cast("long").alias("tip_cents"),
        F.round(c("trip_distance")*1000).cast("long").alias("distance_milli")).dropna()
    base=base.where("fare_cents BETWEEN 0 AND 1000000 AND tip_cents BETWEEN 0 AND 1000000 AND distance_milli BETWEEN 0 AND 1000000 AND zone BETWEEN 1 AND 265 AND dropzone BETWEEN 1 AND 265 AND dropoff >= pickup")
    # Sorted projected records; identical projected duplicates are retained and indistinguishable.
    order=[F.col(x) for x in base.columns]
    subset=base.orderBy(*order).limit(n+1)
    seed=subset.withColumn("id",(F.row_number().over(Window.orderBy(*order))-1).cast("long")).select("id","pickup","dropoff","zone","dropzone","fare_cents","tip_cents","distance_milli")
    seed.write.mode("errorifexists").parquet(str(run/"seed"))
    frozen=read_seed(sp,run)
    if frozen.count()!=n+1: raise ValueError("Insufficient eligible taxi records")
    frozen.where(F.col("id")==n).write.mode("errorifexists").parquet(str(run/"late_file"))
    frozen.where(F.col("id")<n).withColumn("note",F.lit("BASE")).createOrReplaceTempView("initial_seed")
    location=expected_location(run).as_uri().replace("'","''")
    sql(sp,f"CREATE DATABASE {DB} LOCATION '{location}'")
    create(sp,"trips","SELECT * FROM initial_seed")
    return {"base_records":n,"late_records":1,"source_columns":need,"source":source}
def oracle(sp,run,n,k,corrupt=False,ids=None,only=None):
    """Independent DAG-free expected values from immutable Parquet seed, not recovered tables."""
    seed=read_seed(sp,run)
    if ids is not None: seed=seed.where(F.col("id").isin(list(ids)))
    if corrupt:
        seed=seed.withColumn("fare_cents",F.when(F.col("id").isin(list(fault_ids(n,k))),F.col("fare_cents")+FAULT_DELTA).otherwise(F.col("fare_cents")))
    expected=seed.withColumn("note",F.when(F.col("id")==n-1,F.lit("VALID_A")).when(F.col("id")==n-2,F.lit("VALID_B")).otherwise(F.lit("BASE")))
    # Integer values within the declared filter are exactly representable.
    f=F.col("fare_cents")+F.pmod(F.col("zone"),F.lit(7))*10
    tip=F.col("tip_cents")+F.floor(F.col("fare_cents")/F.lit(10)).cast("long")
    rec=f+tip; quality=rec+F.col("distance_milli")
    expr={"fare_calc":f,"tip_calc":tip,"reconciliation":rec,"quality":quality,"report":2*rec+quality}
    out={}
    for t in (only,) if only else TABLES:
        actual=sp.table(q(t))
        if ids is not None: actual=actual.where(F.col("id").isin(list(ids)))
        exp=expected if t=="trips" else expected.select("id",expr[t].cast("long").alias("value"))
        exp=exp.select(*actual.columns)
        missing=exp.exceptAll(actual).count()
        unexpected=actual.exceptAll(exp).count()
        out[t]={"missing":missing,"unexpected":unexpected,"match":missing==unexpected==0}
    return out
def check_all(o): return all(x["match"] for x in o.values())
def commits(sp,before,after):
    out={}
    for t in TABLES:
        out[t]=[r.asDict(recursive=True) for r in DeltaTable.forName(sp,q(t)).history(after[t]-before[t]+1).select("version","operation","operationMetrics","userMetadata").collect() if r["version"]>before[t]]
    return out
def perform(sp,run,task,n,k,source,variant):
    ids=fault_ids(n,k)
    if task=="ingest": return ingest(sp,run,n,source)
    if task.startswith("clean_"):
        t=task[6:];create(sp,t,selection(t));return {"table":t,"version":version(sp,t)}
    if task=="inject_fault":
        sql(sp,f"UPDATE {q('trips')} SET fare_cents=fare_cents+{FAULT_DELTA} WHERE id IN ("+",".join(map(str,ids))+")",md("ROOT","deployment",entities("trips",ids),entities("trips",ids),"fault_fare"))
        row=DeltaTable.forName(sp,q("trips")).history(1).first()
        atom(run/"root.json",{"timestamp":row["timestamp"].isoformat(),"version":row["version"],"ids":ids})
        for i,label in [(n-1,"VALID_A"),(n-2,"VALID_B")]:
            sql(sp,f"UPDATE {q('trips')} SET note='{label}' WHERE id={i}",md(label,"business",entities("trips",[i]),entities("trips",[i]),"note"))
        return {"root_version":row["version"],"fault_ids":ids}
    if task.startswith("fault_"):
        t=task[6:];merge(sp,t,ids,meta_for(t,ids,"DEP_","pipeline"))
        return {"table":t,"version":version(sp,t)}
    if task=="ingest_late":
        sp.read.parquet(str(run/"late_file")).withColumn("note",F.lit("BASE")).createOrReplaceTempView("late_seed")
        sql(sp,f"INSERT INTO {q('trips')} SELECT * FROM late_seed",md("LATE_TRIP","business",[],entities("trips",[n]),"ingest"))
        for t in DERIVED:
            sql(sp,f"INSERT INTO {q(t)} {selection(t,[n])}",meta_for(t,[n],"LATE_","business"))
        return {"late_id":n,"versions":versions(sp)}
    if task=="recover":
        corrupt=oracle(sp,run,n,k,True); clean=oracle(sp,run,n,k)
        if not check_all(corrupt) or any(x["missing"]!=k or x["unexpected"]!=k for x in clean.values()):
            raise RuntimeError(f"Fault injection oracle failed: {corrupt}, {clean}")
        registry=RuleRegistry()
        for t in DERIVED:
            rule="rule_"+t
            def fn(session,target=t):merge(session,target,ids)
            def validator(session,action,target=t):return check_all(oracle(session,run,n,k,ids=ids,only=target))
            registry.register(rule,fn);registry.register_validator(rule,validator)
        root=json.loads((run/"root.json").read_text())
        before=versions(sp)
        timing=[]
        def read(session,database,tables):
            start=perf_counter()
            try:
                if variant=="parallel":
                    # Each thread reads exactly one table through the original reader.
                    return parallel_snapshot(lambda t:snapshot_versions(session,database,[t])[t],tables)
                return snapshot_versions(session,database,tables)
            finally: timing.append(perf_counter()-start)
        start=perf_counter()
        with patch.object(framework,"snapshot_versions",read):
            result=framework.SelectiveRecoveryFramework(sp,max_changed_rows=k).causal_recover(
                database=DB,starting_table="trips",estimated_fault_time=datetime.fromisoformat(root["timestamp"]),
                tables=TABLES,registry=registry,root_event_id="ROOT",root_key_columns=("id",),
                require_approval=False,deployment_profile=DeploymentProfile("isolated_synthetic"))
        elapsed=perf_counter()-start
        after=versions(sp)
        evidence=commits(sp,before,after)
        actions={a["table_name"]:set(a["write_set"]) for a in result.get("actions",[])}
        expected={t:set(entities(t,ids)) for t in TABLES}
        payload=dict(status=result["status"],variant=variant,recovery_seconds=elapsed,snapshot_calls=len(timing),snapshot_seconds=sum(timing),
                     framework_report=result,corrupt_oracle=corrupt,pre_recovery_clean_oracle=clean,
                     before=before,after=after,commits=evidence,actions_exact=actions==expected,
                     one_commit_per_table=all(after[t]==before[t]+1 and len(evidence[t])==1 for t in TABLES))
        atom(run/"recovery.json",payload)
        if result["status"]!="PASS" or not payload["actions_exact"] or not payload["one_commit_per_table"]:
            raise RuntimeError("Recovery gate failed; see recovery.json")
        return {"status":"PASS","recovery_seconds":elapsed}
    if task=="validate":
        o=oracle(sp,run,n,k)
        rec=json.loads((run/"recovery.json").read_text())
        checks={"full_independent_oracle":check_all(o),"versions_unchanged_during_validation":versions(sp)==rec["after"],
                "all_faulty_rows_corrected":rec["actions_exact"],"six_recovery_commits":rec["one_commit_per_table"]}
        data={"status":"PASS" if all(checks.values()) else "FAIL","checks":checks,"oracle":o,
              "rows_per_table":n+1,"total_rows":(n+1)*len(TABLES),"variant":variant,"faults":k,
              "recovery_seconds":rec["recovery_seconds"],"snapshot_calls":rec["snapshot_calls"],"snapshot_seconds":rec["snapshot_seconds"]}
        atom(run/"final_result.json",data)
        if data["status"]!="PASS": raise RuntimeError("Final validation failed")
        return data
    raise ValueError(task)
def main():
    p=argparse.ArgumentParser();p.add_argument("task",choices=TASKS); a=p.parse_args()
    run=Path(os.environ["DELTA_PHASE5_RUN"]).resolve()
    if not (run/"RUN_MARKER").is_file(): raise RuntimeError("Refuse non-experiment run directory")
    n=int(os.environ["DELTA_PHASE5_ROWS"]);k=int(os.environ["DELTA_PHASE5_FAULTS"])
    fault_ids(n,k)
    variant=os.environ["DELTA_PHASE5_VARIANT"];source=os.environ["DELTA_PHASE5_SOURCE"]
    if variant not in ("reference","parallel"): raise ValueError("variant")
    if shutil.disk_usage(run).free<int(os.environ.get("MIN_FREE_GIB","25"))*1024**3: raise RuntimeError("Disk safety gate")
    os.chdir(run); started=perf_counter()
    spark=configure_spark_with_delta_pip(SparkSession.builder.appName("Phase5-"+a.task).master("local[4]")
        .config("spark.sql.catalogImplementation","hive").config("spark.sql.warehouse.dir",(run/"warehouse").as_uri())
        .config("spark.hadoop.hive.metastore.schema.verification","true")
        .config("spark.hadoop.datanucleus.schema.autoCreateAll","false")
        .config("spark.hadoop.hive.metastore.uris","").config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions","4").config("spark.sql.session.timeZone","UTC")
        .config("spark.ui.enabled","false").config("spark.ui.showConsoleProgress","false").enableHiveSupport()).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        catalog=verify_catalog(spark,run,a.task)
        result=perform(spark,run,a.task,n,k,source,variant)
        if a.task=="ingest":
            verify_catalog(spark,run,"post_ingest")
        result["catalog_evidence"]=catalog
        atom(run/"task_evidence"/(a.task+".json"),{"status":"PASS","task":a.task,"seconds":perf_counter()-started,"data":result})
    finally:spark.stop()
if __name__=="__main__":main()
