from datetime import datetime

import pytest

from src.decision_engine.engine import CausalState, Decision, DecisionEngine
from src.lineage.metadata import parse_user_metadata
from src.lineage.graph import CausalGraph
from src.discovery.fault_scope import CommitEvidence, FaultCandidate, ImpactScope
from src.recovery.integrated import classify_scope


def test_confirmed_root_is_excluded():
    event = parse_user_metadata(
        "event_id=ROOT;actor=pipeline;lineage_status=complete;"
        "write_set=members:M002"
    )

    state = CausalState(set(), set())

    result = DecisionEngine().classify(
        event,
        state,
        confirmed_root_event_id="ROOT",
    )

    assert result == Decision.EXCLUDE
    assert state.known_taint == {"members:M002"}


def test_deployment_is_not_automatically_root():
    event = parse_user_metadata(
        "event_id=DEPLOY;actor=deployment;lineage_status=complete;"
        "read_set=x:1;write_set=x:2"
    )

    state = CausalState(set(), set())

    result = DecisionEngine().classify(
        event,
        state,
        confirmed_root_event_id="OTHER",
    )

    assert result == Decision.SAFE_REPLAY


def test_downstream_taint_propagates_to_recompute():
    engine = DecisionEngine()
    state = CausalState(set(), set())

    root = parse_user_metadata(
        "event_id=ROOT;actor=pipeline;lineage_status=complete;"
        "write_set=members:M002"
    )

    child = parse_user_metadata(
        "event_id=CHILD;actor=application;lineage_status=complete;"
        "read_set=members:M002;write_set=orders:O002"
    )

    assert engine.classify(
        root, state, confirmed_root_event_id="ROOT"
    ) == Decision.EXCLUDE

    assert engine.classify(
        child, state, confirmed_root_event_id="ROOT"
    ) == Decision.RECOMPUTE

    assert state.known_taint == {
        "members:M002",
        "orders:O002",
    }


def test_causal_graph_descendants():
    events = [
        parse_user_metadata(
            "event_id=ROOT;actor=pipeline;lineage_status=complete;"
            "write_set=members:M002"
        ),
        parse_user_metadata(
            "event_id=E1;actor=application;lineage_status=complete;"
            "read_set=members:M002;write_set=orders:O002"
        ),
        parse_user_metadata(
            "event_id=E2;actor=application;lineage_status=complete;"
            "read_set=orders:O002;write_set=payments:P002"
        ),
    ]

    graph = CausalGraph()

    for event in events:
        graph.add_event(event)

    assert graph.descendants({"members:M002"}) == {
        "members:M002",
        "orders:O002",
        "payments:P002",
    }


def test_unresolvable_causal_order_abstains():
    root_event = parse_user_metadata(
        "event_id=ROOT;actor=pipeline;lineage_status=complete;"
        "read_set=A;write_set=A"
    )

    blocked_event = parse_user_metadata(
        "event_id=BLOCKED;actor=application;lineage_status=complete;"
        "read_set=C;write_set=B;rule=blocked_rule"
    )

    root = FaultCandidate(
        table_name="root_table",
        version=1,
        timestamp=datetime(2026, 9, 25, 12, 0, 0),
        operation="UPDATE",
        event_id="ROOT",
        actor="pipeline",
        write_set=("A",),
        user_metadata="",
        distance_seconds=0.0,
    )

    root_commit = CommitEvidence(
        table_name="root_table",
        version=1,
        timestamp=root.timestamp,
        operation="UPDATE",
        user_metadata="",
        event=root_event,
    )

    blocked_commit = CommitEvidence(
        table_name="child_table",
        version=1,
        timestamp=datetime(2026, 9, 25, 12, 1, 0),
        operation="UPDATE",
        user_metadata="",
        event=blocked_event,
    )

    scope = ImpactScope(
        root=root,
        root_entities={"A"},
        impacted_entities={"A", "B", "C"},
        impacted_tables={"root_table", "child_table"},
        causal_events=[root_commit, blocked_commit],
        graph=None,
    )

    with pytest.raises(
        ValueError,
        match="ABSTAIN: causal ordering cannot be established safely",
    ):
        classify_scope(scope)


def test_prior_recovery_commit_must_not_contaminate_incident_plan():
    """
    A framework-generated recovery commit is provenance from a previous
    recovery operation. It must not be treated as an original application
    event when reconstructing the incident that preceded that recovery.
    """
    root_event = parse_user_metadata(
        "event_id=ROOT;actor=pipeline;lineage_status=complete;"
        "read_set=members:M002;write_set=members:M002;"
        "rule=faulty_member_status"
    )

    downstream_event = parse_user_metadata(
        "event_id=DEP;actor=application;lineage_status=complete;"
        "read_set=members:M002;write_set=orders:O002;"
        "rule=order_status_from_member"
    )

    recovery_event = parse_user_metadata(
        "event_id=REC_ROOT;actor=recovery;lineage_status=complete;"
        "read_set=members:M002;write_set=members:M002;"
        "rule=cdf_preimage"
    )

    root = FaultCandidate(
        table_name="members",
        version=1,
        timestamp=datetime(2026, 9, 25, 12, 0, 0),
        operation="UPDATE",
        event_id="ROOT",
        actor="pipeline",
        write_set=frozenset({"members:M002"}),
        user_metadata="",
        distance_seconds=0.0,
    )

    events = [
        CommitEvidence(
            table_name="members",
            version=1,
            timestamp=datetime(2026, 9, 25, 12, 0, 0),
            operation="UPDATE",
            user_metadata="",
            event=root_event,
        ),
        CommitEvidence(
            table_name="orders",
            version=1,
            timestamp=datetime(2026, 9, 25, 12, 1, 0),
            operation="UPDATE",
            user_metadata="",
            event=downstream_event,
        ),
        CommitEvidence(
            table_name="members",
            version=2,
            timestamp=datetime(2026, 9, 25, 12, 2, 0),
            operation="MERGE",
            user_metadata="",
            event=recovery_event,
        ),
    ]

    graph = CausalGraph()
    for item in events:
        graph.add_event(item.event)

    scope = ImpactScope(
        root=root,
        root_entities={"members:M002"},
        impacted_entities={"members:M002", "orders:O002"},
        impacted_tables={"members", "orders"},
        causal_events=events,
        graph=graph,
    )

    decisions = classify_scope(scope)

    event_ids = [x.event_id for x in decisions]

    assert "ROOT" in event_ids
    assert "DEP" in event_ids

    # Safety requirement:
    # previous framework-generated recovery provenance must not become
    # another original causal action for this incident.
    assert "REC_ROOT" not in event_ids


def test_recovery_event_is_not_eligible_as_fault_root_candidate():
    """
    Framework-generated recovery provenance must remain auditable in history
    but must not be eligible as an original incident fault-root candidate.
    """
    from src.discovery.fault_scope import is_fault_root_eligible

    original_event = parse_user_metadata(
        "event_id=ROOT;actor=pipeline;lineage_status=complete;"
        "read_set=members:M002;write_set=members:M002;"
        "rule=faulty_member_status"
    )

    recovery_event = parse_user_metadata(
        "event_id=REC_ROOT;actor=recovery;lineage_status=complete;"
        "read_set=members:M002;write_set=members:M002;"
        "rule=cdf_preimage"
    )

    assert is_fault_root_eligible(original_event) is True
    assert is_fault_root_eligible(recovery_event) is False


def test_rule_registry_can_verify_trusted_rule_without_execution():
    """
    Planning must be able to verify that a recomputation rule is registered
    without retrieving or executing the callable.
    """
    from src.recovery.rule_registry import RuleRegistry

    registry = RuleRegistry()

    def trusted_rule(spark):
        raise AssertionError("Planning must not execute the rule")

    registry.register("trusted_rule", trusted_rule)

    assert registry.contains("trusted_rule") is True
    assert registry.contains("missing_rule") is False


def test_execution_plan_requires_real_registered_recompute_rules():
    """
    A causal plan is execution-ready only when every RECOMPUTE action
    references a rule actually present in the trusted RuleRegistry.

    Planning must not execute any registered callable.
    """
    from src.causal.execution_plan import build_execution_plan
    from src.recovery.rule_registry import RuleRegistry
    from src.causal.integration import CausalPlanItem

    registry = RuleRegistry()

    executed = []

    def order_rule(spark):
        executed.append("order")

    registry.register("order_status_from_member", order_rule)

    actions = [
        CausalPlanItem(
            event_id="ROOT",
            table_name="members",
            decision="EXCLUDE",
            rule_id="faulty_member_status",
            executable=True,
            reason="Confirmed root",
        ),
        CausalPlanItem(
            event_id="DEP1",
            table_name="orders",
            decision="RECOMPUTE",
            rule_id="order_status_from_member",
            executable=True,
            reason="Causal descendant",
        ),
    ]

    plan = build_execution_plan(actions, registry)

    assert plan.ready is True
    assert plan.abstain_reasons == ()
    assert [x.event_id for x in plan.actions] == ["ROOT", "DEP1"]

    # Building the plan must never execute a recovery rule.
    assert executed == []


def test_execution_plan_abstains_for_missing_recompute_rule():
    """
    Missing trusted recomputation semantics must block the whole execution
    plan rather than allowing partial recovery.
    """
    from src.causal.execution_plan import build_execution_plan
    from src.recovery.rule_registry import RuleRegistry
    from src.causal.integration import CausalPlanItem

    registry = RuleRegistry()

    actions = [
        CausalPlanItem(
            event_id="ROOT",
            table_name="members",
            decision="EXCLUDE",
            rule_id="faulty_member_status",
            executable=True,
            reason="Confirmed root",
        ),
        CausalPlanItem(
            event_id="DEP1",
            table_name="orders",
            decision="RECOMPUTE",
            rule_id="missing_rule",
            executable=True,
            reason="Causal descendant",
        ),
    ]

    plan = build_execution_plan(actions, registry)

    assert plan.ready is False
    assert len(plan.abstain_reasons) == 1
    assert "missing_rule" in plan.abstain_reasons[0]


def test_recovery_metadata_is_structured_and_identifiable():
    """
    Recovery-generated Delta commits must be explicitly identifiable so that
    later incident discovery can retain them for audit while excluding them
    from original incident fault-root and causal-event discovery.
    """
    from src.recovery.provenance import build_recovery_metadata
    from src.lineage.metadata import parse_user_metadata

    raw = build_recovery_metadata(
        event_id="REC_TEST_001",
        phase="root_restore",
        read_set=["members:M002"],
        write_set=["members:M002"],
        rule_id="cdf_preimage",
        run_id="RUN_123",
    )

    event = parse_user_metadata(raw)

    assert event.event_id == "REC_TEST_001"
    assert event.actor == "recovery"
    assert event.phase == "root_restore"
    assert event.lineage_status == "complete"
    assert event.read_set == {"members:M002"}
    assert event.write_set == {"members:M002"}
    assert event.rule == "cdf_preimage"

    assert "run_id=RUN_123" in raw


def test_root_executor_accepts_optional_recovery_metadata():
    import inspect
    from src.recovery.executor import execute_cell_restore
    sig = inspect.signature(execute_cell_restore)
    assert "recovery_metadata" in sig.parameters
    assert sig.parameters["recovery_metadata"].default is None


def test_causal_plan_items_retain_lineage_for_recovery_provenance():
    from src.causal.integration import CausalPlanItem
    item = CausalPlanItem("E1", "orders", "RECOMPUTE", "r", True, "ok",
                          ("members:M1",), ("orders:O1",))
    assert item.read_set == ("members:M1",)
    assert item.write_set == ("orders:O1",)


def test_rule_registry_exposes_ids_without_callables():
    from src.recovery.rule_registry import RuleRegistry
    r = RuleRegistry(); r.register("b", lambda spark: None); r.register("a", lambda spark: None)
    assert r.ids() == ("a", "b")
