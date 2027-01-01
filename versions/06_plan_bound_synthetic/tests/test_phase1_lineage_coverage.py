from datetime import datetime

import pytest

from src.discovery import fault_scope
from src.discovery.fault_scope import (
    CommitEvidence,
    FaultCandidate,
)
from src.lineage.metadata import parse_user_metadata


ROOT_TIME = datetime(2026, 9, 21, 10, 0, 0)

ROOT_METADATA = (
    "event_id=ROOT;"
    "actor=pipeline;"
    "lineage_status=complete;"
    "write_set=members:M001"
)


def make_root():
    return FaultCandidate(
        table_name="members",
        version=1,
        timestamp=ROOT_TIME,
        operation="UPDATE",
        event_id="ROOT",
        actor="pipeline",
        write_set=frozenset({"members:M001"}),
        user_metadata=ROOT_METADATA,
        distance_seconds=0.0,
    )


def make_commit(version, timestamp, operation, metadata):
    return CommitEvidence(
        table_name="members",
        version=version,
        timestamp=timestamp,
        operation=operation,
        user_metadata=metadata,
        event=parse_user_metadata(metadata),
    )


def discover(monkeypatch, later_commit):
    commits = [
        make_commit(1, ROOT_TIME, "UPDATE", ROOT_METADATA),
        later_commit,
    ]

    monkeypatch.setattr(
        fault_scope,
        "history_evidence",
        lambda spark, database, table: commits,
    )

    return fault_scope.discover_impact_scope(
        None,
        "research_test",
        make_root(),
        ["members"],
    )


def test_missing_metadata_after_root_abstains(monkeypatch):
    commit = make_commit(
        2,
        datetime(2026, 9, 21, 10, 5),
        "UPDATE",
        None,
    )

    with pytest.raises(ValueError, match="ABSTAIN"):
        discover(monkeypatch, commit)


def test_incomplete_lineage_after_root_abstains(monkeypatch):
    commit = make_commit(
        2,
        datetime(2026, 9, 21, 10, 5),
        "UPDATE",
        "event_id=E002;"
        "lineage_status=incomplete;"
        "write_set=members:M002",
    )

    with pytest.raises(ValueError, match="ABSTAIN"):
        discover(monkeypatch, commit)


def test_unknown_event_before_root_is_ignored(monkeypatch):
    commit = make_commit(
        0,
        datetime(2026, 9, 21, 9, 0),
        "WRITE",
        None,
    )

    result = discover(monkeypatch, commit)

    assert result.root.event_id == "ROOT"


def test_optimize_without_lineage_is_allowed(monkeypatch):
    commit = make_commit(
        2,
        datetime(2026, 9, 21, 10, 5),
        "OPTIMIZE",
        None,
    )

    result = discover(monkeypatch, commit)

    assert result.root.event_id == "ROOT"
