from __future__ import annotations
from dataclasses import dataclass
from typing import Any, Dict, List
from pyspark.sql import SparkSession

CDF_META = {"_change_type","_commit_version","_commit_timestamp"}

@dataclass(frozen=True)
class CellChange:
    table_name: str
    key: Dict[str, Any]
    column_name: str
    data_type: str
    before_value: Any
    after_value: Any

def _key_tuple(row, key_columns):
    return tuple(row[c] for c in key_columns)

def read_update_changes(
    spark: SparkSession,
    full_table_name: str,
    version: int,
    key_columns: List[str],
) -> List[CellChange]:
    """
    Generic Delta CDF update reader.
    Pairs update_preimage/update_postimage by configured primary key and
    compares all non-key business columns using Spark's actual schema.
    No business values or business column names are hard-coded.
    """
    df=spark.sql(
        f"SELECT * FROM table_changes('{full_table_name}', {int(version)}, {int(version)}) "
        "WHERE _change_type IN ('update_preimage','update_postimage')"
    )
    schema={f.name:f.dataType.simpleString() for f in df.schema.fields
            if f.name not in CDF_META}
    business=[c for c in schema if c not in key_columns]

    pre={}
    post={}
    for r in df.collect():
        k=_key_tuple(r,key_columns)
        if r["_change_type"]=="update_preimage": pre[k]=r
        elif r["_change_type"]=="update_postimage": post[k]=r

    if set(pre)!=set(post):
        raise ValueError(f"CDF pre/post key mismatch: pre={set(pre)} post={set(post)}")

    out=[]
    for k in sorted(pre, key=lambda x: repr(x)):
        a,b=pre[k],post[k]
        key={c:a[c] for c in key_columns}
        for c in business:
            # Python equality is safe here because Spark already materialized typed values.
            if a[c] != b[c]:
                out.append(CellChange(full_table_name,key,c,schema[c],a[c],b[c]))
    return out

def changed_entities(changes: List[CellChange], short_table_name: str, key_columns: List[str]):
    """Entity strings for current lineage engine; supports composite keys deterministically."""
    seen=set()
    for ch in changes:
        key="|".join(f"{c}={ch.key[c]}" for c in key_columns)
        seen.add(f"{short_table_name}:{key}")
    return seen
