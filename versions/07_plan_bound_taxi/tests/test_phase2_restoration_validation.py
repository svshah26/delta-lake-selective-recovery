from types import SimpleNamespace

from src.recovery import validator


def make_plan(
    expected=None,
    key=("O001",),
    key_columns=("order_id",),
):

    change = SimpleNamespace(
        key=key,
        column="amount",
        before=expected,
        after=100,
    )

    return SimpleNamespace(
        target="orders",
        key_columns=key_columns,
        changes=[change],
    )


def install_rows(monkeypatch, rows):

    monkeypatch.setattr(
        validator,
        "current_rows",
        lambda *args: rows,
    )


def test_missing_record_with_expected_null_fails(monkeypatch):

    install_rows(monkeypatch, [])

    plan = make_plan(expected=None)

    failures = validator.validate_restored(None, plan)

    assert failures


def test_duplicate_current_records_fail(monkeypatch):

    install_rows(
        monkeypatch,
        [
            {"order_id": "O001", "amount": 10},
            {"order_id": "O001", "amount": 10},
        ],
    )

    plan = make_plan(expected=10)

    failures = validator.validate_restored(None, plan)

    assert failures


def test_existing_null_value_is_valid(monkeypatch):

    install_rows(
        monkeypatch,
        [
            {"order_id": "O001", "amount": None},
        ],
    )

    plan = make_plan(expected=None)

    assert validator.validate_restored(None, plan) == []


def test_composite_key_validation(monkeypatch):

    install_rows(
        monkeypatch,
        [
            {
                "order_id": "O001",
                "line_id": "L001",
                "amount": 10,
            },
            {
                "order_id": "O001",
                "line_id": "L002",
                "amount": 20,
            },
        ],
    )

    plan = make_plan(
        expected=20,
        key=("O001", "L002"),
        key_columns=("order_id", "line_id"),
    )

    assert validator.validate_restored(None, plan) == []


def test_incorrect_restored_value_fails(monkeypatch):

    install_rows(
        monkeypatch,
        [
            {"order_id": "O001", "amount": 999},
        ],
    )

    plan = make_plan(expected=10)

    failures = validator.validate_restored(None, plan)

    assert failures

