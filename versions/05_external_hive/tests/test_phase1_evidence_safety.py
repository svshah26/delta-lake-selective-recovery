from src.decision_engine.engine import (
    CausalState,
    Decision,
    DecisionEngine,
)
from src.lineage.metadata import parse_user_metadata


def test_mixed_known_and_uncertain_dependency():
    state = CausalState(
        known_taint={"members:M001"},
        uncertain={"orders:O001"},
    )

    event = parse_user_metadata(
        "event_id=E001;"
        "lineage_status=complete;"
        "read_set=members:M001,orders:O001;"
        "write_set=payments:P001"
    )

    result = DecisionEngine().classify(event, state)

    assert result == Decision.ABSTAIN
    assert "payments:P001" in state.uncertain


def test_incomplete_event_preserves_uncertainty():
    state = CausalState(
        known_taint={"orders:O001"},
        uncertain=set(),
    )

    event = parse_user_metadata(
        "event_id=E002;"
        "lineage_status=incomplete;"
        "write_set=orders:O001"
    )

    result = DecisionEngine().classify(event, state)

    assert result == Decision.ABSTAIN
    assert "orders:O001" in state.uncertain


def test_known_taint_without_uncertainty():
    state = CausalState(
        known_taint={"members:M001"},
        uncertain=set(),
    )

    event = parse_user_metadata(
        "event_id=E003;"
        "lineage_status=complete;"
        "read_set=members:M001;"
        "write_set=orders:O001"
    )

    result = DecisionEngine().classify(event, state)

    assert result == Decision.RECOMPUTE
    assert "orders:O001" in state.known_taint
