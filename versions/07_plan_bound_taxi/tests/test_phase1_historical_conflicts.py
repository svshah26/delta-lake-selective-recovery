from types import SimpleNamespace

import pytest

from src.safety import conflict_checker


def make_changeset():
    change = SimpleNamespace(
        key=("O001",),
        column="shipping_fee",
        before=15,
        after=75,
    )

    return SimpleNamespace(
        target="orders",
        version=1,
        key_columns=("order_id",),
        changed_keys={("O001",)},
        changes=[change],
    )


def install_mock_evidence(monkeypatch, rows):
    monkeypatch.setattr(
        conflict_checker,
        "current_rows",
        lambda *args: [
            {
                "order_id": "O001",
                "shipping_fee": 75,
                "notes": "Updated",
            }
        ],
    )

    monkeypatch.setattr(
        conflict_checker,
        "_later_cdf_rows",
        lambda *args: rows,
        raising=False,
    )


def test_same_cell_changed_and_returned(monkeypatch):
    rows = [
        {
            "order_id": "O001",
            "shipping_fee": 75,
            "_commit_version": 2,
            "_change_type": "update_preimage",
        },
        {
            "order_id": "O001",
            "shipping_fee": 50,
            "_commit_version": 2,
            "_change_type": "update_postimage",
        },
        {
            "order_id": "O001",
            "shipping_fee": 50,
            "_commit_version": 3,
            "_change_type": "update_preimage",
        },
        {
            "order_id": "O001",
            "shipping_fee": 75,
            "_commit_version": 3,
            "_change_type": "update_postimage",
        },
    ]

    install_mock_evidence(monkeypatch, rows)

    changeset = make_changeset()

    conflicts = conflict_checker.find_same_cell_conflicts(
        None, changeset
    )

    assert len(conflicts) == 1


def test_unrelated_column_change_is_safe(monkeypatch):
    rows = [
        {
            "order_id": "O001",
            "shipping_fee": 75,
            "notes": "Original",
            "_commit_version": 2,
            "_change_type": "update_preimage",
        },
        {
            "order_id": "O001",
            "shipping_fee": 75,
            "notes": "Updated",
            "_commit_version": 2,
            "_change_type": "update_postimage",
        },
    ]

    install_mock_evidence(monkeypatch, rows)

    conflicts = conflict_checker.find_same_cell_conflicts(
        None, make_changeset()
    )

    assert conflicts == []


def test_missing_later_cdf_abstains(monkeypatch):
    install_mock_evidence(monkeypatch, [])

    def unavailable(*args):
        raise ValueError("ABSTAIN: Later CDF unavailable")

    monkeypatch.setattr(
        conflict_checker,
        "_later_cdf_rows",
        unavailable,
        raising=False,
    )

    with pytest.raises(ValueError, match="ABSTAIN"):
        conflict_checker.find_same_cell_conflicts(
            None, make_changeset()
        )
