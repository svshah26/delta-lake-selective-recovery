from __future__ import annotations

from dataclasses import dataclass, field
from time import perf_counter
from typing import Any

from src.recovery.executor import execute_cell_restore
from src.recovery.rule_registry import RuleRegistry
from src.recovery.provenance import build_recovery_metadata, recovery_commit_metadata
from src.recovery.validator import validate_restored


@dataclass
class CausalExecutionResult:
    status: str
    executed_events: list[str] = field(default_factory=list)
    preserved_events: list[str] = field(default_factory=list)
    validation_failures: list[Any] = field(default_factory=list)
    error: str | None = None
    timings_seconds: dict[str, float] = field(default_factory=dict)


def execute_causal_plan(spark, execution_plan, root_plan, registry, run_id: str, fence=None) -> CausalExecutionResult:
    """Execute a prevalidated causal plan in causal order.

    EXCLUDE restores the confirmed root from CDF. RECOMPUTE invokes only trusted
    registry callables. SAFE_REPLAY is deliberately a no-op: current legitimate
    activity is preserved. This executor is fail-fast but multi-table Delta writes
    are not globally atomic; callers must report any mid-plan failure explicitly.
    """
    if not execution_plan.ready:
        return CausalExecutionResult("ABSTAIN", error="; ".join(execution_plan.abstain_reasons))

    # Validate the complete plan before any mutation.
    actions = tuple(execution_plan.actions)

    roots = [
        action for action in actions
        if action.decision == "EXCLUDE"
    ]

    if len(roots) != 1:
        return CausalExecutionResult(
            "ABSTAIN",
            error=(
                "Expected exactly one confirmed root; "
                f"found {len(roots)}"
            ),
        )

    if root_plan is None:
        return CausalExecutionResult(
            "ABSTAIN",
            error="Confirmed root restoration plan is missing",
        )

    if actions[0].decision != "EXCLUDE":
        return CausalExecutionResult(
            "ABSTAIN",
            error="Confirmed root must be the first action",
        )

    seen = set()
    validators = {}

    for action in actions:
        if not action.event_id or action.event_id in seen:
            return CausalExecutionResult(
                "ABSTAIN",
                error="Missing or duplicate recovery event ID",
            )

        seen.add(action.event_id)

        if action.decision not in {
            "EXCLUDE", "RECOMPUTE", "SAFE_REPLAY"
        }:
            return CausalExecutionResult(
                "ABSTAIN",
                error=(
                    f"Non-executable decision: "
                    f"{action.decision}"
                ),
            )

        if action.decision == "RECOMPUTE":
            try:
                trusted = (
                    bool(action.rule_id)
                    and registry.contains(action.rule_id)
                    and callable(registry.get(action.rule_id))
                )
            except Exception:
                trusted = False

            if not trusted:
                return CausalExecutionResult(
                    "ABSTAIN",
                    error=(
                        f"Missing or untrusted recompute rule: "
                        f"{action.rule_id}"
                    ),
                )

            try:
                validator = registry.get_validator(action.rule_id)

                if not callable(validator):
                    raise ValueError("Invalid validator")

                validators[action.event_id] = validator
                if isinstance(registry, RuleRegistry):
                    registry.validate_scope(action)

            except Exception as exc:
                return CausalExecutionResult(
                    "ABSTAIN",
                    error=(
                        f"Missing or invalid validator for "
                        f"{action.rule_id}: {exc}"
                    ),
                )

    executed, preserved, failures, timings = [], [], [], {}
    root_done = False
    mutation_attempted = False
    total_start = perf_counter()
    try:
        for action in actions:
            started = perf_counter()
            if fence is not None:
                fence.before_action(action)
            if action.decision == "EXCLUDE":
                if root_done:
                    raise RuntimeError("Multiple EXCLUDE actions are not supported in one causal execution plan")
                metadata = build_recovery_metadata(
                    event_id=f"REC_{run_id[:8]}_ROOT", phase="root_restore",
                    read_set=action.write_set, write_set=action.write_set,
                    rule_id="cdf_preimage", run_id=run_id,
                )
                mutation_attempted = True
                execute_cell_restore(spark, root_plan, recovery_metadata=metadata)
                if fence is not None:
                    fence.after_action(action, metadata)
                bad = validate_restored(spark, root_plan)
                if bad:
                    failures.extend(bad)
                    raise RuntimeError(f"Root restoration validation failed on {len(bad)} cells")
                root_done = True
                executed.append(action.event_id)

            elif action.decision == "RECOMPUTE":
                fn = registry.get(action.rule_id)
                metadata = build_recovery_metadata(
                    event_id=f"REC_{run_id[:8]}_{action.event_id}", phase="recompute",
                    read_set=action.read_set, write_set=action.write_set,
                    rule_id=action.rule_id, run_id=run_id,
                )
                with recovery_commit_metadata(spark, metadata):
                    mutation_attempted = True
                    if isinstance(registry, RuleRegistry) and registry.is_plan_bound(action.rule_id):
                        fn(spark, action)
                    else:
                        fn(spark)

                if fence is not None:
                    fence.after_action(action, metadata)

                # Validate the recomputed data before continuing.
                validator = validators[action.event_id]

                try:
                    valid = validator(spark, action)
                except Exception as exc:
                    failures.append({
                        "event_id": action.event_id,
                        "rule_id": action.rule_id,
                        "reason": str(exc),
                        "type": "VALIDATION_ERROR",
                    })
                    raise RuntimeError(
                        f"Downstream validation error: "
                        f"{action.event_id}"
                    ) from exc

                if valid is not True:
                    failures.append({
                        "event_id": action.event_id,
                        "rule_id": action.rule_id,
                        "type": "VALIDATION_FAILED",
                    })

                    raise RuntimeError(
                        f"Downstream validation failed: "
                        f"{action.event_id}"
                    )

                # Only validated actions are marked completed.
                executed.append(action.event_id)

            elif action.decision == "SAFE_REPLAY":
                preserved.append(action.event_id)

            else:
                raise RuntimeError(f"Unexpected executable decision: {action.decision}")

            timings[action.event_id] = perf_counter() - started

        if fence is not None:
            fence.verify()
        timings["total"] = perf_counter() - total_start
        return CausalExecutionResult("PASS", executed, preserved, failures, timings_seconds=timings)
    except Exception as exc:
        timings["total"] = perf_counter() - total_start
        status = (
            "PARTIAL_OR_UNKNOWN"
            if mutation_attempted
            else ("ABSTAIN" if fence is not None else "FAIL")
        )

        return CausalExecutionResult(
            status, executed, preserved,
            failures, str(exc), timings
        )
