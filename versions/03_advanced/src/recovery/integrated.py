from dataclasses import dataclass
from datetime import datetime
from typing import Dict, List, Sequence, Set

from src.decision_engine.engine import CausalState, Decision, DecisionEngine
from src.discovery.fault_scope import CommitEvidence, FaultCandidate, ImpactScope


@dataclass(frozen=True)
class IntegratedDecision:
    event_id: str
    table_name: str
    decision: Decision
    read_set: tuple
    write_set: tuple
    rule_id: str | None


def ordered_impacted_events(scope: ImpactScope) -> List[CommitEvidence]:
    """
    Order events using causal readiness, not cross-table Delta version numbers.
    Timestamps are used only as a deterministic tie-breaker among ready events.
    """
    root_id = scope.root.event_id
    candidates = [
        x for x in scope.causal_events
        if x.event.event_id
        # Recovery-generated commits are audit/provenance evidence from a
        # previous recovery operation, not original incident events to replay
        # or recompute while reconstructing the pre-recovery incident history.
        and (x.event.actor or "").strip().lower() != "recovery"
        and (
            x.event.event_id == root_id
            or bool(set(x.event.write_set) & scope.impacted_entities)
        )
    ]

    def ts(x):
        v=x.timestamp
        return v if isinstance(v, datetime) else datetime.fromisoformat(str(v))

    remaining=sorted(candidates,key=lambda x:(ts(x),x.table_name,x.version))
    ordered=[]
    available=set(scope.root.write_set)

    # Put confirmed root first.
    roots=[x for x in remaining if x.event.event_id==root_id]
    if len(roots)!=1:
        raise ValueError(f"Expected exactly one confirmed root history event, found {len(roots)}")
    root=roots[0]
    ordered.append(root)
    remaining.remove(root)

    # Causal topological walk. Independent impacted writes can be appended when
    # their reads do not intersect the impacted entity set.
    while remaining:
        progressed=False
        for x in list(remaining):
            reads=set(x.event.read_set)
            impacted_reads=reads & scope.impacted_entities
            if not impacted_reads or impacted_reads <= available:
                ordered.append(x)
                available.update(x.event.write_set)
                remaining.remove(x)
                progressed=True
        if not progressed:
            unresolved = [
                f"{x.event.event_id or '<missing>'}"
                f"@{x.table_name}:V{x.version}"
                for x in remaining
            ]
            raise ValueError(
                "ABSTAIN: causal ordering cannot be established safely for "
                + ", ".join(unresolved)
            )
    return ordered


def classify_scope(scope: ImpactScope) -> List[IntegratedDecision]:
    engine=DecisionEngine()
    state=CausalState(set(),set())
    out=[]
    for x in ordered_impacted_events(scope):
        d=engine.classify(x.event,state,confirmed_root_event_id=scope.root.event_id)
        out.append(IntegratedDecision(
            event_id=x.event.event_id,
            table_name=x.table_name,
            decision=d,
            read_set=tuple(sorted(x.event.read_set)),
            write_set=tuple(sorted(x.event.write_set)),
            rule_id=x.event.rule,
        ))
    return out
