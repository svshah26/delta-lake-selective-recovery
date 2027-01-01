"""Scoped instrumentation; timings are inclusive, and nested stages must not be summed."""
from collections import defaultdict
from contextlib import ExitStack, contextmanager
from functools import wraps
from time import perf_counter
from unittest.mock import patch

@contextmanager
def profile_recovery(compact=False):
    from src.framework import framework
    from src.discovery import fault_scope
    from src.causal import executor
    from src.safety.deployment import VersionFence
    from src.lineage.graph import CausalGraph
    from experiments.advanced.compact_graph import CompactCausalGraph
    stats = defaultdict(lambda: {"calls": 0, "seconds": 0.0})
    graph_cls = CompactCausalGraph if compact else CausalGraph

    def instrument(obj, attr, label, stack):
        original = getattr(obj, attr)
        @wraps(original)
        def wrapped(*args, **kwargs):
            start = perf_counter()
            try:
                return original(*args, **kwargs)
            finally:
                stats[label]["calls"] += 1
                stats[label]["seconds"] += perf_counter() - start
        stack.enter_context(patch.object(obj, attr, wrapped))

    with ExitStack() as stack:
        stack.enter_context(patch.object(fault_scope, "CausalGraph", graph_cls))
        for obj, attr, label in [
            (framework.SelectiveRecoveryFramework, "causal_preview", "preview"),
            (fault_scope, "history_evidence", "history_read"),
            (graph_cls, "add_event", "graph_build"),
            (graph_cls, "descendants", "graph_traversal"),
            (framework, "discover_update_changes", "root_cdf"),
            (framework, "find_same_cell_conflicts", "historical_conflicts"),
            (framework, "snapshot_versions", "version_snapshots"),
            (framework, "execute_causal_plan", "execution"),
            (executor, "execute_cell_restore", "root_restore"),
            (executor, "validate_restored", "root_validation"),
            (VersionFence, "verify", "fence_verify"),
            (VersionFence, "after_action", "fence_after_action"),
        ]:
            instrument(obj, attr, label, stack)
        yield stats
