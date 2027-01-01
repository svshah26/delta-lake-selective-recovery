from __future__ import annotations
from src.scope.scope import DeltaTarget
from src.scope.application_config import load_application
from src.discovery.delta_discovery import discover_database, discover_root, dedupe


def resolve_scope(spark, request, config_dir="config/applications"):
    if request.table:
        return "table", [DeltaTarget(request.table,"table")], None
    if request.database:
        return "database", discover_database(spark,request.database), None
    if request.roots:
        found=[]
        for root in request.roots: found.extend(discover_root(root))
        return "roots", dedupe(found), None
    cfg=load_application(request.application,config_dir)
    found=[]
    for db in cfg.databases: found.extend(discover_database(spark,db))
    for root in cfg.roots: found.extend(discover_root(root))
    for t in cfg.tables:
        found.append(DeltaTarget(t.table or t.path, "table" if t.table else "path", tuple(t.key_columns)))
    return "application", dedupe(found), cfg
