from types import SimpleNamespace

import pytest

from src.cdf import change_discovery


class FakeCDF:
    """Simulate CDF evidence and track collection behavior."""

    def __init__(self, rows):
        self.rows = rows
        self.limit_calls = []
        self.collect_sizes = []

        self.schema = SimpleNamespace(
            fields=[
                SimpleNamespace(
                    name=name,
                    dataType=SimpleNamespace(
                        simpleString=lambda: "string"
                    ),
                )
                for name in [
                    "order_id",
                    "amount",
                    "_change_type",
                ]
            ]
        )

    def select(self, column):
        values = sorted({
            (row[column],) for row in self.rows
        })

        return SimpleNamespace(
            distinct=lambda: SimpleNamespace(
                collect=lambda: values
            )
        )

    def collect(self):
        self.collect_sizes.append(len(self.rows))
        return self.rows

    def limit(self, count):
        self.limit_calls.append(count)

        def bounded_collect():
            rows = self.rows[:count]
            self.collect_sizes.append(len(rows))
            return rows

        return SimpleNamespace(
            collect=bounded_collect
        )


def make_row(key, amount, change_type):
    return {
        "order_id": key,
        "amount": amount,
        "_change_type": change_type,
    }


def pair(key, before=10, after=20):
    return [
        make_row(key, before, "update_preimage"),
        make_row(key, after, "update_postimage"),
    ]


def install_cdf(monkeypatch, rows):
    df = FakeCDF(rows)

    monkeypatch.setattr(
        change_discovery,
        "read_version",
        lambda *args: df,
    )

    return df


def discover(max_rows=10000, key_columns=None):
    return change_discovery.discover_update_changes(
        None,
        "orders",
        1,
        ["order_id"] if key_columns is None else key_columns,
        max_rows,
    )


def test_cdf_collection_is_bounded(monkeypatch):

    df = install_cdf(
        monkeypatch,
        pair("O001") +
        pair("O002") +
        pair("O003"),
    )

    with pytest.raises(ValueError, match="threshold"):
        discover(max_rows=2)

    assert df.limit_calls == [5]
    assert df.collect_sizes == [5]


def test_exact_threshold_is_allowed(monkeypatch):

    install_cdf(
        monkeypatch,
        pair("O001") + pair("O002"),
    )

    result = discover(max_rows=2)

    assert len(result.changed_keys) == 2
    assert len(result.changes) == 2
    assert result.changed_columns == {"amount"}


def test_duplicate_preimage_abstains(monkeypatch):

    rows = pair("O001") + [
        make_row("O001", 15, "update_preimage"),
    ]

    install_cdf(monkeypatch, rows)

    with pytest.raises(ValueError, match="(?i)duplicate"):
        discover()


def test_duplicate_postimage_abstains(monkeypatch):

    rows = pair("O001") + [
        make_row("O001", 25, "update_postimage"),
    ]

    install_cdf(monkeypatch, rows)

    with pytest.raises(ValueError, match="(?i)duplicate"):
        discover()


def test_null_recovery_key_abstains(monkeypatch):

    install_cdf(monkeypatch, pair(None))

    with pytest.raises(ValueError, match="(?i)null"):
        discover()


def test_empty_key_configuration_abstains(monkeypatch):

    install_cdf(monkeypatch, pair("O001"))

    with pytest.raises(ValueError, match="(?i)key"):
        discover(key_columns=[])


def test_unsupported_change_type_is_not_recovered(monkeypatch):

    install_cdf(
        monkeypatch,
        pair("O001") + [
            make_row("O002", 50, "insert"),
        ],
    )

    result = discover()

    assert result.unsupported_types == {"insert"}
    assert result.changes == []

