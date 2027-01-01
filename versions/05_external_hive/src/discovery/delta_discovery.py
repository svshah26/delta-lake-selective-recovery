from __future__ import annotations
from pathlib import Path
from typing import Iterable
from src.scope.scope import DeltaTarget


def _is_delta_dir(path: Path) -> bool:
    return path.is_dir() and (path / "_delta_log").is_dir()


def discover_database(spark, database: str) -> list[DeltaTarget]:
    out=[]
    for row in spark.sql(f"SHOW TABLES IN `{database}`").collect():
        name=row["tableName"]
        full=f"{database}.{name}"
        try:
            detail=spark.sql(f"DESCRIBE DETAIL {full}").first()
            if detail and str(detail["format"]).lower()=="delta": out.append(DeltaTarget(full,"table"))
        except Exception:
            continue
    return out


def discover_root(root: str) -> list[DeltaTarget]:
    base=Path(root).expanduser().resolve()
    if not base.exists(): return []
    if _is_delta_dir(base): return [DeltaTarget(str(base),"path")]
    out=[]
    for log in base.rglob("_delta_log"):
        parent=log.parent
        if parent.is_dir(): out.append(DeltaTarget(str(parent),"path"))
    return out


def dedupe(targets: Iterable[DeltaTarget]) -> list[DeltaTarget]:
    seen={};
    for t in targets:
        key=(t.kind,t.identifier)
        if key not in seen or (not seen[key].key_columns and t.key_columns): seen[key]=t
    return list(seen.values())
