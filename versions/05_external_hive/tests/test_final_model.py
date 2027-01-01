from concurrent.futures import ThreadPoolExecutor
import random
from experiments.final.model import TABLES, DERIVED, DEPS, TASKS, values, fault_ids, parallel_snapshot, FAULT_DELTA

def test_dag_dependency_order():
    known={"trips"}
    for t in DERIVED:
        assert set(DEPS[t])<=known
        known.add(t)
    assert len(TASKS)==15 and len(set(TASKS))==15

def test_fault_reaches_every_derived_record():
    rng=random.Random(20270101)
    for _ in range(500):
        args=(rng.randrange(1000000),rng.randrange(1000000),rng.randrange(1,266),rng.randrange(1000000))
        good=values(*args);bad=values(args[0]+FAULT_DELTA,*args[1:])
        assert all(good[x]!=bad[x] for x in DERIVED)

def test_snapshot_equivalence_and_scope():
    original={name:(i,f"event{i}") for i,name in enumerate(TABLES)}
    observed=parallel_snapshot(original.__getitem__,TABLES)
    assert observed==original
    assert set(observed)==set(TABLES)

def test_snapshot_errors_fail_closed():
    try:
        parallel_snapshot(lambda _: (_ for _ in ()).throw(RuntimeError("missing")),TABLES)
    except RuntimeError as e:
        assert "missing" in str(e)
    else: raise AssertionError("Snapshot error swallowed")

def test_fault_ids_and_legitimate_separation():
    ids=fault_ids(1000,500)
    assert len(ids)==500 and set(ids).isdisjoint({998,999,1000})
    for n,k in [(10,1),(1000,0),(1000,501)]:
        try:fault_ids(n,k)
        except ValueError:pass
        else:raise AssertionError("Invalid design accepted")
