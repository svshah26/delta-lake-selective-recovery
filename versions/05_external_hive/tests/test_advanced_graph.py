import random
from types import SimpleNamespace
from src.lineage.graph import CausalGraph
from experiments.advanced.compact_graph import CompactCausalGraph

def test_randomized_equivalence():
    rng = random.Random(824)
    nodes = [str(i) for i in range(35)]
    for _ in range(120):
        graphs = [CausalGraph(), CompactCausalGraph()]
        for _ in range(35):
            event = SimpleNamespace(read_set=set(rng.sample(nodes,rng.randrange(0,12))),
                                    write_set=set(rng.sample(nodes,rng.randrange(0,12))))
            for graph in graphs:
                graph.add_event(event)
        for _ in range(5):
            roots = rng.sample(nodes,rng.randrange(0,5))
            assert graphs[0].descendants(roots) == graphs[1].descendants(roots)

def test_cycle_and_disconnected():
    g=CompactCausalGraph()
    for a,b in [("a","b"),("b","c"),("c","a"),("x","y")]:
        g.add_event(SimpleNamespace(read_set={a},write_set={b}))
    assert g.descendants(iter(["a"])) == {"a","b","c"}
    assert g.descendants(["x"]) == {"x","y"}
