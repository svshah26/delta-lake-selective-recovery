import argparse
import json
import statistics
from pathlib import Path
from time import perf_counter

from src.causal.integration import CausalPlanItem
from src.causal.execution_plan import build_execution_plan
from src.recovery.rule_registry import RuleRegistry

import src.causal.execution_plan as module

parser = argparse.ArgumentParser()
parser.add_argument("--release", required=True)
parser.add_argument("--output", required=True)
args = parser.parse_args()

registry = RuleRegistry()

registry.register_plan_bound(
    "trusted_rule",
    lambda spark, action: None,
    lambda action: True
)

registry.register_validator(
    "trusted_rule",
    lambda spark, action: True
)

def action(event, decision, writes, table="orders"):
    return CausalPlanItem(
        event_id=event,
        table_name=table,
        decision=decision,
        rule_id="trusted_rule",
        executable=True,
        reason="Benchmark",
        read_set=(),
        write_set=tuple(writes)
    )

print("Release:", args.release)
print("Loaded implementation:", module.__file__)

results = []

for size in (100, 1000, 10000, 100000, 1000000):

    keys = tuple(f"orders:{i}" for i in range(size))

    root = action(
        "ROOT", "EXCLUDE",
        ["members:9"], "members"
    )

    dependent = action(
        "DEPENDENT", "RECOMPUTE", keys
    )

    for overlap in (False, True):

        independent = action(
            "INDEPENDENT",
            "SAFE_REPLAY",
            tuple(
                f"orders:{i}"
                for i in (
                    range(100)
                    if overlap
                    else range(size, size + 100)
                )
            )
        )

        actions = [root, dependent, independent]

        # Warm-up.
        build_execution_plan(actions, registry)

        timings = []

        for _ in range(5):
            start = perf_counter()

            plan = build_execution_plan(actions, registry)

            timings.append(
                (perf_counter() - start) * 1000
            )

        expected_ready = not (
            args.release == "RC4" and overlap
        )

        record = {
            "release": args.release,
            "affected_entities": size,
            "independent_entities": 100,
            "overlap": overlap,
            "ready": plan.ready,
            "expected_ready": expected_ready,
            "policy_match": plan.ready == expected_ready,
            "median_ms": statistics.median(timings),
            "min_ms": min(timings),
            "max_ms": max(timings),
            "samples_ms": timings,
        }

        results.append(record)

        print(json.dumps(record), flush=True)

        Path(args.output).write_text(
            json.dumps(results, indent=2)
        )

assert all(r["policy_match"] for r in results)

print("PLANNING BENCHMARK: PASS")
