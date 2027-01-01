from __future__ import annotations
from collections import defaultdict
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from src.cdf.cdf_reader import read_version
from src.recovery.provenance import recovery_commit_metadata
from src.safety.conflict_checker import current_rows, _key_filter


def execute_cell_restore(spark,plan,recovery_metadata=None):
    target=plan.target; keys=list(plan.key_columns)
    cdf=read_version(spark,target,plan.root_version).where(F.col("_change_type")=="update_preimage")
    current=spark.table(target.identifier) if target.kind=="table" else spark.read.format("delta").load(target.identifier)
    changed_by_col=defaultdict(set)
    for ch in plan.changes: changed_by_col[ch.column].add(ch.key)
    affected={ch.key for ch in plan.changes}
    if not affected or any(ch.column in keys for ch in plan.changes):
        raise ValueError("ABSTAIN: Empty or invalid restoration plan")
    observed = current_rows(spark, target, keys, affected)
    bykey = {tuple(row[c] for c in keys): row for row in observed}
    for change in plan.changes:
        if change.key not in bykey or bykey[change.key][change.column] != change.after:
            raise ValueError("ABSTAIN: Root record absent or changed before mutation")
    condition = _key_filter(affected, keys)
    pre = cdf.where(condition)
    cur = current.where(condition)
    p=pre.alias("p"); c=cur.alias("c")
    join=None
    for k in keys:
        eq=F.col(f"p.{k}").eqNullSafe(F.col(f"c.{k}")); join=eq if join is None else join&eq
    joined=p.join(c,join,"inner")
    exprs=[]
    for col in current.columns:
        if col in keys: exprs.append(F.col(f"c.{col}").alias(col)); continue
        keyset=changed_by_col.get(col,set())
        if not keyset: exprs.append(F.col(f"c.{col}").alias(col)); continue
        match = _key_filter(keyset, [f"c.{name}" for name in keys])
        exprs.append(F.when(match,F.col(f"p.{col}")).otherwise(F.col(f"c.{col}")).alias(col))
    src=joined.select(*exprs)
    if target.kind=="table": dt=DeltaTable.forName(spark,target.identifier)
    else: dt=DeltaTable.forPath(spark,target.identifier)
    cond=" AND ".join([f"t.`{k}` <=> s.`{k}`" for k in keys])
    assignments={c:f"s.`{c}`" for c in changed_by_col}
    with recovery_commit_metadata(spark, recovery_metadata):
        dt.alias("t").merge(src.alias("s"),cond).whenMatchedUpdate(set=assignments).execute()
