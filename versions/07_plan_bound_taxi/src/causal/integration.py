from dataclasses import dataclass
from src.discovery.fault_scope import discover_impact_scope
from src.recovery.integrated import classify_scope
from src.decision_engine.engine import Decision

@dataclass(frozen=True)
class CausalPlanItem:
    event_id: str
    table_name: str
    decision: str
    rule_id: str | None
    executable: bool
    reason: str
    read_set: tuple[str, ...] = ()
    write_set: tuple[str, ...] = ()

def build_causal_preview(spark, database, root, tables, registered_rule_ids=()):
    scope=discover_impact_scope(spark,database,root,list(tables))
    registered=set(registered_rule_ids)
    actions=[]; abstain=[]
    for d in classify_scope(scope):
        ok=True
        if d.decision==Decision.EXCLUDE:
            reason="Confirmed root: exclude faulty effect; root restoration uses CDF evidence."
        elif d.decision==Decision.RECOMPUTE:
            if not d.rule_id:
                ok=False; reason="RECOMPUTE requires a trusted rule_id."
            elif d.rule_id not in registered:
                ok=False; reason=f"Rule {d.rule_id!r} is not registered/trusted."
            else:
                reason=f"Causal descendant; trusted rule {d.rule_id!r} is available."
        elif d.decision==Decision.SAFE_REPLAY:
            reason="Independent of known taint under available complete lineage."
        else:
            ok=False
            reason=(
                "Insufficient or conflicting causal evidence: ABSTAIN. "
                f"write_set={sorted(d.write_set)}"
            )
        if not ok: abstain.append(f"{d.event_id}: {reason}")
        actions.append(CausalPlanItem(d.event_id or "<missing>", d.table_name, d.decision.value, d.rule_id, ok, reason, tuple(d.read_set), tuple(d.write_set)))
    return scope,actions,abstain

def print_causal_preview(root,scope,actions,abstain):
    print("\n"+"="*105)
    print("INTEGRATED CAUSAL RECOVERY PREVIEW — READ ONLY")
    print("="*105)
    print(f"Confirmed root : {root.event_id}")
    print(f"Root table     : {root.table_name}")
    print(f"Root version   : {root.version}")
    print(f"Impacted tables: {sorted(scope.impacted_tables)}")
    print(f"Impacted entities: {sorted(scope.impacted_entities)}")
    print("\nCAUSAL ACTION PLAN")
    print("-"*105)
    for i,a in enumerate(actions,1):
        print(f"[{i}] {a.event_id:18} | {a.table_name:24} | {a.decision:11} | executable={'YES' if a.executable else 'NO'}")
        print(f"    rule  : {a.rule_id}")
        print(f"    reason: {a.reason}")
    print()
    if abstain:
        print("EXECUTION GATE: ABSTAIN")
        for x in abstain: print("  - "+x)
    else:
        print("EXECUTION GATE: READY FOR CONTROLLED EXECUTION TEST")
    print("NOTE: v1 performs no Delta mutation.")
    print("="*105)
