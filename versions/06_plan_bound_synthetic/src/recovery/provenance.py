from __future__ import annotations

from collections.abc import Iterable
from contextlib import contextmanager


def _csv(values: Iterable[str]) -> str:
    return ",".join(str(v) for v in values)


def build_recovery_metadata(*, event_id: str, phase: str, read_set: Iterable[str],
                            write_set: Iterable[str], rule_id: str, run_id: str) -> str:
    """Build structured metadata for a framework-generated Delta commit."""
    for name, value in (("event_id", event_id), ("phase", phase),
                        ("rule_id", rule_id), ("run_id", run_id)):
        if not value:
            raise ValueError(f"{name} is required")
    return ";".join([
        f"event_id={event_id}", "actor=recovery", f"phase={phase}",
        "lineage_status=complete", f"read_set={_csv(read_set)}",
        f"write_set={_csv(write_set)}", f"rule={rule_id}", f"run_id={run_id}",
    ])


@contextmanager
def recovery_commit_metadata(spark, metadata: str | None):
    """Temporarily attach userMetadata to Delta commits and always clear it."""
    key = "spark.databricks.delta.commitInfo.userMetadata"
    if metadata:
        spark.conf.set(key, metadata)
    try:
        yield
    finally:
        if metadata:
            try:
                spark.conf.unset(key)
            except Exception:
                # Clearing provenance must never mask the original execution error.
                pass
