from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime
from typing import Any

DATA_CHANGING={"UPDATE","MERGE","DELETE","WRITE"}

@dataclass(frozen=True)
class CandidateEvent:
    target: Any
    version: int
    timestamp: Any
    operation: str
    user_metadata: str | None
    distance_seconds: float


def _dt(x):
    if isinstance(x,datetime): return x.replace(tzinfo=None) if x.tzinfo else x
    return datetime.fromisoformat(str(x).replace("Z","+00:00")).replace(tzinfo=None)


def history_df(spark,target):
    if target.kind=="table": return spark.sql(f"DESCRIBE HISTORY {target.identifier}")
    escaped=target.identifier.replace("'","''")
    return spark.sql(f"DESCRIBE HISTORY delta.`{escaped}`")


def find_candidates(spark, targets, suspected_time: str, window_minutes=15):
    suspected=_dt(suspected_time); out=[]
    for target in targets:
        try: rows=history_df(spark,target).select("version","timestamp","operation","userMetadata").collect()
        except Exception: continue
        for r in rows:
            op=(r["operation"] or "").upper(); ts=r["timestamp"]
            if op not in DATA_CHANGING or ts is None: continue
            dist=abs((_dt(ts)-suspected).total_seconds())
            if dist <= window_minutes*60:
                out.append(CandidateEvent(target,int(r["version"]),ts,op,r["userMetadata"],dist))
    return sorted(out,key=lambda x:(x.distance_seconds,str(x.timestamp),x.target.identifier,x.version))
