from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

from src.causal.integration import CausalPlanItem
from src.recovery.rule_registry import RuleRegistry


@dataclass(frozen=True)
class CausalExecutionPlan:
    """
    Validated bridge between causal planning and mutation-capable execution.

    Building this object performs validation only. It never executes a
    recovery rule and never mutates Delta state.
    """
    actions: tuple[CausalPlanItem, ...]
    ready: bool
    abstain_reasons: tuple[str, ...]


def build_execution_plan(
    actions: Sequence[CausalPlanItem],
    registry: RuleRegistry,
) -> CausalExecutionPlan:
    """
    Validate whether a causal action plan is safe to hand to an executor.

    Safety rules:
      - Existing non-executable/ABSTAIN actions block execution.
      - EXCLUDE is permitted without requiring its historical rule_id in
        RuleRegistry; root restoration is handled separately from CDF.
      - Every RECOMPUTE action requires a non-empty rule_id.
      - Every RECOMPUTE rule_id must exist in the trusted RuleRegistry.
      - SAFE_REPLAY requires no recomputation callable at planning time.
      - Unknown decisions fail closed.
    """
    reasons: list[str] = []

    for action in actions:
        if not action.executable:
            reasons.append(
                f"{action.event_id}: causal action is not executable: "
                f"{action.reason}"
            )
            continue

        if action.decision == "EXCLUDE":
            # Root exclusion/restoration uses CDF evidence, not the
            # historical business rule that originally produced the fault.
            continue

        if action.decision == "RECOMPUTE":
            if not action.rule_id:
                reasons.append(
                    f"{action.event_id}: RECOMPUTE requires a trusted rule_id."
                )
            elif not registry.contains(action.rule_id):
                reasons.append(
                    f"{action.event_id}: recomputation rule "
                    f"{action.rule_id!r} is not registered/trusted."
                )
            continue

        if action.decision == "SAFE_REPLAY":
            continue

        if action.decision == "ABSTAIN":
            reasons.append(
                f"{action.event_id}: causal decision is ABSTAIN."
            )
            continue

        reasons.append(
            f"{action.event_id}: unknown causal decision "
            f"{action.decision!r}; execution blocked."
        )

    # Historical Write-Overlap Protection (HWOP).
    # Index all planned mutation targets before checking independent
    # writes. This makes the safety check order-independent.
    mutation_owners: dict[str, set[str]] = {}

    for action in actions:
        if action.decision in ("EXCLUDE", "RECOMPUTE"):
            for entity in action.write_set:
                mutation_owners.setdefault(
                    entity, set()
                ).add(action.event_id)

    for action in actions:
        if action.decision != "SAFE_REPLAY":
            continue

        overlap = sorted(
            set(action.write_set) & mutation_owners.keys()
        )

        if overlap:
            conflicting_events = sorted({
                owner
                for entity in overlap
                for owner in mutation_owners[entity]
            })

            reasons.append(
                f"{action.event_id}: HWOP historical write overlap; "
                f"entities={overlap}; "
                f"mutation_events={conflicting_events}. "
                "Independent write preservation cannot be guaranteed."
            )

    return CausalExecutionPlan(
        actions=tuple(actions),
        ready=not reasons,
        abstain_reasons=tuple(reasons),
    )
