from types import SimpleNamespace

import pytest

from src.safety import conflict_checker
from src.safety.deployment import DeploymentProfile, VersionFence


def test_unknown_isolation_abstains():
    with pytest.raises(ValueError, match="isolation"):
        DeploymentProfile().authorize()


def test_unimplemented_atomic_mode_abstains():
    with pytest.raises(ValueError, match="Atomic"):
        DeploymentProfile("externally_quiesced", "available").authorize()


def test_declared_isolation_supported():
    DeploymentProfile("isolated_synthetic").authorize()
    DeploymentProfile("externally_quiesced").authorize()


def test_version_drift_detected():
    observed = {"members": (1, "root"), "orders": (1, "dep")}
    fence = VersionFence(lambda: dict(observed), observed)
    observed["orders"] = (2, "other")
    with pytest.raises(ValueError, match="drift"):
        fence.verify()


def test_expected_commit_accepted():
    observed = {"members": (1, "root"), "orders": (1, "dep")}
    fence = VersionFence(lambda: dict(observed), observed)
    action = SimpleNamespace(table_name="members")
    fence.before_action(action)
    observed["members"] = (2, "expected")
    fence.after_action(action, "expected")
    fence.verify()


def test_unexpected_extra_commit_detected():
    observed = {"members": (1, "root"), "orders": (1, "dep")}
    fence = VersionFence(lambda: dict(observed), observed)
    observed["members"] = (2, "expected")
    observed["orders"] = (2, "unexpected")
    with pytest.raises(ValueError, match="footprint"):
        fence.after_action(SimpleNamespace(table_name="members"), "expected")


def test_wrong_commit_metadata_detected():
    observed = {"members": (1, "root")}
    fence = VersionFence(lambda: dict(observed), observed)
    observed["members"] = (2, "unexpected")
    with pytest.raises(ValueError, match="provenance"):
        fence.after_action(SimpleNamespace(table_name="members"), "expected")


class FakeDF:
    def __init__(self, rows):
        self.rows = rows
        self.limit_called = None

    def where(self, condition):
        return self

    def limit(self, n):
        self.limit_called = n
        return SimpleNamespace(collect=lambda: self.rows[:n])


def fake_current(monkeypatch, rows):
    df = FakeDF(rows)
    monkeypatch.setattr(conflict_checker, "_key_filter", lambda *a: True)
    spark = SimpleNamespace(table=lambda name: df)
    target = SimpleNamespace(kind="table", identifier="orders")
    return spark, target, df


def test_current_collection_bounded(monkeypatch):
    spark, target, df = fake_current(monkeypatch, [{"id": 1}] * 4)
    with pytest.raises(ValueError, match="Duplicate"):
        conflict_checker.current_rows(spark, target, ["id"], {(1,)})
    assert df.limit_called == 2


def test_duplicate_even_with_missing_key_rejected(monkeypatch):
    spark, target, df = fake_current(monkeypatch, [{"id": 1}, {"id": 1}])
    with pytest.raises(ValueError, match="Duplicate"):
        conflict_checker.current_rows(spark, target, ["id"], {(1,), (2,)})


def test_unique_current_keys_allowed(monkeypatch):
    spark, target, df = fake_current(monkeypatch, [{"id": 1}, {"id": 2}])
    assert len(conflict_checker.current_rows(spark, target, ["id"], {(1,), (2,)})) == 2
    assert df.limit_called == 3


def test_executor_fence_blocks_root_before_mutation(monkeypatch):
    from test_phase1_execution_safety import setup_executor, action, plan
    from src.causal import executor
    calls, registry = setup_executor(monkeypatch)
    def fail_before(_):
        raise ValueError("version drift")
    result = executor.execute_causal_plan(
        None, plan(action("ROOT", "EXCLUDE")), object(), registry, "test",
        fence=SimpleNamespace(before_action=fail_before))
    assert result.status == "ABSTAIN"
    assert not calls


def test_executor_fence_halts_after_unexpected_commit(monkeypatch):
    from test_phase1_execution_safety import setup_executor, action, plan
    from src.causal import executor
    calls, registry = setup_executor(monkeypatch)
    def fail_after(*args):
        raise ValueError("unexpected commit")
    result = executor.execute_causal_plan(
        None, plan(action("ROOT", "EXCLUDE"),
                   action("DEP", "RECOMPUTE", "trusted_rule")),
        object(), registry, "test",
        fence=SimpleNamespace(before_action=lambda _: None, after_action=fail_after))
    assert result.status == "PARTIAL_OR_UNKNOWN"
    assert calls == ["root_restore"]
    assert not result.executed_events
