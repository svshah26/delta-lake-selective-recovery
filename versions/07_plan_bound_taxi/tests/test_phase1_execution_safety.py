from contextlib import nullcontext
from types import SimpleNamespace

from src.causal import executor


def action(event_id, decision, rule_id=None):
    return SimpleNamespace(
        event_id=event_id,
        decision=decision,
        rule_id=rule_id,
        read_set=(),
        write_set=(),
    )


def plan(*actions):
    return SimpleNamespace(
        ready=True,
        abstain_reasons=(),
        actions=actions,
    )


def setup_executor(monkeypatch, fail=False):
    calls = []

    def restore(*args, **kwargs):
        calls.append("root_restore")

    def recompute(spark):
        calls.append("recompute")

        if fail:
            raise RuntimeError(
                "Simulated downstream execution failure"
            )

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
        get=lambda rule_id: recompute,
        contains=lambda rule_id: rule_id == "trusted_rule",
        get_validator=lambda rule_id: (
            lambda spark, action: True
        ),
    )

    return calls, registry


def test_missing_root_blocks_all_execution(monkeypatch):
    calls, registry = setup_executor(monkeypatch)

    result = executor.execute_causal_plan(
        None,
        plan(
            action("E001", "RECOMPUTE", "trusted_rule")
        ),
        None,
        registry,
        "test_missing_root",
    )

    assert result.status == "ABSTAIN"
    assert calls == []


def test_multiple_roots_block_all_execution(monkeypatch):
    calls, registry = setup_executor(monkeypatch)

    result = executor.execute_causal_plan(
        None,
        plan(
            action("ROOT1", "EXCLUDE"),
            action("ROOT2", "EXCLUDE"),
        ),
        object(),
        registry,
        "test_multiple_roots",
    )

    assert result.status == "ABSTAIN"
    assert calls == []


def test_partial_failure_reported_explicitly(monkeypatch):
    calls, registry = setup_executor(
        monkeypatch,
        fail=True,
    )

    result = executor.execute_causal_plan(
        None,
        plan(
            action("ROOT", "EXCLUDE"),
            action("E001", "RECOMPUTE", "trusted_rule"),
            action("E002", "RECOMPUTE", "trusted_rule"),
        ),
        object(),
        registry,
        "test_partial_failure",
    )

    assert result.status == "PARTIAL_OR_UNKNOWN"
    assert result.executed_events == ["ROOT"]
    assert calls == ["root_restore", "recompute"]


def test_valid_execution_still_passes(monkeypatch):
    calls, registry = setup_executor(monkeypatch)

    result = executor.execute_causal_plan(
        None,
        plan(
            action("ROOT", "EXCLUDE"),
            action("E001", "RECOMPUTE", "trusted_rule"),
            action("E002", "SAFE_REPLAY"),
        ),
        object(),
        registry,
        "test_valid_execution",
    )

    assert result.status == "PASS"
    assert calls == ["root_restore", "recompute"]
    assert result.preserved_events == ["E002"]
