from types import SimpleNamespace

import pytest

from src.decision_engine.engine import (
    Decision,
    DecisionEngine,
    CausalState,
)

from src.causal.integration import CausalPlanItem
from src.causal.execution_plan import build_execution_plan
from src.recovery.rule_registry import RuleRegistry


def event(event_id, reads=(), writes=(), lineage="complete"):
    return SimpleNamespace(
        event_id=event_id,
        read_set=set(reads),
        write_set=set(writes),
        lineage_status=lineage,
    )


def seeded_state():
    engine = DecisionEngine()
    state = CausalState(set(), set())

    assert engine.classify(
        event("ROOT", writes=["members:9"]),
        state,
        "ROOT",
    ) == Decision.EXCLUDE

    assert engine.classify(
        event(
            "DEPENDENT",
            reads=["members:9"],
            writes=["orders:42"],
        ),
        state,
        "ROOT",
    ) == Decision.RECOMPUTE

    return engine, state


def action(event_id, decision, writes, table="orders"):
    return CausalPlanItem(
        event_id=event_id,
        table_name=table,
        decision=decision,
        rule_id="trusted_rule",
        executable=True,
        reason="Test action",
        read_set=(),
        write_set=tuple(writes),
    )


def registry():
    reg = RuleRegistry()

    reg.register_plan_bound(
        "trusted_rule",
        lambda spark, action: None,
        lambda action: True,
    )

    reg.register_validator(
        "trusted_rule",
        lambda spark, action: True,
    )

    return reg


def test_independent_affected_write_abstains():
    engine, state = seeded_state()

    result = engine.classify(
        event("LATE", writes=["orders:42"]),
        state,
        "ROOT",
    )

    assert result == Decision.ABSTAIN
    assert "orders:42" in state.uncertain


def test_independent_unaffected_write_is_safe():
    engine, state = seeded_state()

    assert engine.classify(
        event("LATE", writes=["orders:99"]),
        state,
        "ROOT",
    ) == Decision.SAFE_REPLAY


def test_dependent_recomputation_remains_supported():
    engine, state = seeded_state()

    assert engine.classify(
        event(
            "NEXT",
            reads=["orders:42"],
            writes=["payments:42"],
        ),
        state,
        "ROOT",
    ) == Decision.RECOMPUTE


def test_uncertainty_propagates_after_overlap():
    engine, state = seeded_state()

    engine.classify(
        event("LATE", writes=["orders:42"]),
        state,
        "ROOT",
    )

    assert engine.classify(
        event(
            "NEXT",
            reads=["orders:42"],
            writes=["payments:42"],
        ),
        state,
        "ROOT",
    ) == Decision.ABSTAIN

    assert "payments:42" in state.uncertain


def test_multiple_overlapping_writes_abstain():
    engine, state = seeded_state()

    for name in ("LATE1", "LATE2", "LATE3"):
        assert engine.classify(
            event(name, writes=["orders:42"]),
            state,
            "ROOT",
        ) == Decision.ABSTAIN


def test_missing_lineage_still_abstains():
    engine, state = seeded_state()

    assert engine.classify(
        event(
            "UNKNOWN",
            writes=["orders:99"],
            lineage="unknown",
        ),
        state,
        "ROOT",
    ) == Decision.ABSTAIN


@pytest.mark.parametrize("reverse_order", [False, True])
def test_full_plan_overlap_blocks_execution(reverse_order):
    root = action(
        "ROOT", "EXCLUDE",
        ["members:9"], "members"
    )

    recompute = action(
        "DEPENDENT", "RECOMPUTE",
        ["orders:42"]
    )

    independent = action(
        "LATE", "SAFE_REPLAY",
        ["orders:42"]
    )

    remaining = [recompute, independent]

    if reverse_order:
        remaining.reverse()

    plan = build_execution_plan(
        [root] + remaining,
        registry(),
    )

    assert not plan.ready

    reasons = " ".join(plan.abstain_reasons)

    assert "HWOP" in reasons
    assert "orders:42" in reasons
    assert "LATE" in reasons
    assert "DEPENDENT" in reasons


def test_full_plan_disjoint_write_is_allowed():
    plan = build_execution_plan(
        [
            action(
                "ROOT", "EXCLUDE",
                ["members:9"], "members"
            ),
            action(
                "DEPENDENT", "RECOMPUTE",
                ["orders:42"]
            ),
            action(
                "LATE", "SAFE_REPLAY",
                ["orders:99"]
            ),
        ],
        registry(),
    )

    assert plan.ready
    assert not plan.abstain_reasons


def test_multitable_overlap_blocks_execution():
    plan = build_execution_plan(
        [
            action(
                "ROOT", "EXCLUDE",
                ["members:9"], "members"
            ),
            action(
                "ORDERS", "RECOMPUTE",
                ["orders:42"]
            ),
            action(
                "PAYMENTS", "RECOMPUTE",
                ["payments:42"], "payments"
            ),
            action(
                "LATE", "SAFE_REPLAY",
                ["payments:42"], "payments"
            ),
        ],
        registry(),
    )

    assert not plan.ready
    assert "payments:42" in " ".join(
        plan.abstain_reasons
    )


def test_root_scope_overlap_blocks_execution():
    plan = build_execution_plan(
        [
            action(
                "ROOT", "EXCLUDE",
                ["members:9"], "members"
            ),
            action(
                "LATE", "SAFE_REPLAY",
                ["members:9"], "members"
            ),
        ],
        registry(),
    )

    assert not plan.ready
