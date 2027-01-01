"""Shared NYC TLC projection, transforms, and evaluation oracle from the prior workload."""
import argparse
import json
import os
import shutil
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

DB="taxi_research"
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
    sql(sp,f"CREATE DATABASE {DB}")
    create(sp,"trips","SELECT * FROM initial_seed")
    return {"base_records":n,"late_records":1,"source_columns":need,"source":source}
def oracle(sp,run,n,k,corrupt=False,ids=None,only=None,affected_ids=None):
    """Independent DAG-free expected values from immutable Parquet seed, not recovered tables."""
    seed=read_seed(sp,run)
    if ids is not None: seed=seed.where(F.col("id").isin(list(ids)))
    if corrupt:
        seed=seed.withColumn("fare_cents",F.when(F.col("id").isin(list(affected_ids if affected_ids is not None else fault_ids(n,k))),F.col("fare_cents")+FAULT_DELTA).otherwise(F.col("fare_cents")))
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
