from contextlib import nullcontext
from types import SimpleNamespace

from src.causal import executor


def make_action(event_id, decision, rule_id=None):
    return SimpleNamespace(
        event_id=event_id,
        decision=decision,
        rule_id=rule_id,
        read_set=(),
        write_set=(),
    )


def run_case(monkeypatch, validator_mode):
    calls = []

    def restore(*args, **kwargs):
        calls.append("root_restore")

    def recompute(spark):
        calls.append("recompute")

    def validate(spark, action):
        calls.append(f"validate:{action.event_id}")

        if validator_mode == "error":
            raise RuntimeError("Simulated validation error")

        return validator_mode == "pass"

    def get_validator(rule_id):
        if validator_mode == "missing":
            raise KeyError("Missing independent validator")

        return validate

    monkeypatch.setattr(
        executor,
        "execute_cell_restore",
        restore,
    )

    monkeypatch.setattr(
        executor,
        "validate_restored",
        lambda *args: [],
    )

    monkeypatch.setattr(
        executor,
        "build_recovery_metadata",
        lambda **kwargs: {},
    )

    monkeypatch.setattr(
        executor,
        "recovery_commit_metadata",
        lambda *args: nullcontext(),
    )

    registry = SimpleNamespace(
        contains=lambda rule_id: True,
        get=lambda rule_id: recompute,
        get_validator=get_validator,
    )

    plan = SimpleNamespace(
        ready=True,
        abstain_reasons=(),
        actions=(
            make_action("ROOT", "EXCLUDE"),
            make_action("E001", "RECOMPUTE", "rule1"),
            make_action("E002", "RECOMPUTE", "rule2"),
        ),
    )

    result = executor.execute_causal_plan(
        None,
        plan,
        object(),
        registry,
        "test_downstream_validation",
    )

    return result, calls


def test_missing_validator_blocks_mutation(monkeypatch):
    result, calls = run_case(monkeypatch, "missing")

    assert result.status == "ABSTAIN"
    assert calls == []


def test_failed_validation_stops_recovery(monkeypatch):
    result, calls = run_case(monkeypatch, "fail")

    assert result.status == "PARTIAL_OR_UNKNOWN"
    assert calls == [
        "root_restore",
        "recompute",
        "validate:E001",
    ]
    assert result.validation_failures


def test_validation_exception_stops_recovery(monkeypatch):
    result, calls = run_case(monkeypatch, "error")

    assert result.status == "PARTIAL_OR_UNKNOWN"
    assert calls == [
        "root_restore",
        "recompute",
        "validate:E001",
    ]


def test_successful_validation_allows_recovery(monkeypatch):
    result, calls = run_case(monkeypatch, "pass")

    assert result.status == "PASS"
    assert calls == [
        "root_restore",
        "recompute",
        "validate:E001",
        "recompute",
        "validate:E002",
    ]
    assert result.executed_events == [
        "ROOT", "E001", "E002"
    ]
