from contextlib import nullcontext
from types import SimpleNamespace
from src.causal import executor
from src.recovery.rule_registry import RuleRegistry

def run(monkeypatch, valid):
    calls=[]
    monkeypatch.setattr(executor,"execute_cell_restore",lambda *a,**k: calls.append("root"))
    monkeypatch.setattr(executor,"validate_restored",lambda *a: [])
    monkeypatch.setattr(executor,"recovery_commit_metadata",lambda *a: nullcontext())
    registry=RuleRegistry()
    root=SimpleNamespace(event_id="ROOT",decision="EXCLUDE",read_set=(),write_set=("members:9",),rule_id=None)
    dep=SimpleNamespace(event_id="D", decision="RECOMPUTE",read_set=("members:9",),write_set=("orders:42",),rule_id="r")
    registry.register_plan_bound("r",lambda s,a: calls.append(a.write_set),lambda a: valid)
    registry.register_validator("r",lambda s,a: a is dep)
    plan=SimpleNamespace(ready=True,abstain_reasons=(),actions=(root,dep))
    result=executor.execute_causal_plan(None,plan,object(),registry,"test")
    return result,calls

def test_plan_bound_receives_actual_action(monkeypatch):
    result,calls=run(monkeypatch,True)
    assert result.status=="PASS"
    assert calls==["root",("orders:42",)]

def test_invalid_scope_stops_before_root(monkeypatch):
    result,calls=run(monkeypatch,False)
    assert result.status=="ABSTAIN"
    assert calls==[]
