"""Deterministic workload specification, independent of Spark."""
from dataclasses import dataclass

ORDER_FANOUT = 4
PAYMENT_FANOUT = 3
FAULT_DELTA = 7
TABLES = ("members", "order_lines", "payment_lines", "order_totals", "payment_totals", "summary")
MUTABLE = ("members", "order_totals", "payment_totals", "summary")
METHODS = ("native_restore", "native_restore_replay", "full_rebuild", "keyed_repair", "selective")


def score(member_id):
    return 1 + member_id % 97


def raw_amount(member_id, line, branch):
    if branch == "order":
        return member_id % 31 + line + 1
    if branch == "payment":
        return member_id % 17 + line + 2
    raise ValueError(branch)


def expected(member_id, corrupt=False):
    factor = score(member_id) + (FAULT_DELTA if corrupt else 0)
    order = sum(raw_amount(member_id, i, "order") for i in range(ORDER_FANOUT)) * factor
    pay = sum(raw_amount(member_id, i, "payment") for i in range(PAYMENT_FANOUT)) * (factor + 1)
    return {"members": factor, "order_totals": order, "payment_totals": pay, "summary": order + pay}


def expected_sql(table, corrupt=False, lo=None, hi=None):
    factor = "(1 + pmod(id,97))"
    if corrupt:
        if lo is None or hi is None:
            raise ValueError("Fault interval is required")
        factor += f" + CASE WHEN id >= {lo} AND id < {hi} THEN {FAULT_DELTA} ELSE 0 END"
    factor = f"({factor})"
    order = f"(({ORDER_FANOUT} * (pmod(id,31)+1) + {ORDER_FANOUT*(ORDER_FANOUT-1)//2}) * {factor})"
    pay = f"(({PAYMENT_FANOUT} * (pmod(id,17)+2) + {PAYMENT_FANOUT*(PAYMENT_FANOUT-1)//2}) * ({factor}+1))"
    return {"members": factor, "order_totals": order, "payment_totals": pay, "summary": f"({order}+{pay})"}[table]


def entities(table, lo, hi):
    return [f"{table}:{i}" for i in range(lo, hi)]


def dependencies(table, lo, hi):
    if table == "order_totals":
        return entities("members", lo, hi) + entities("order_lines", lo*ORDER_FANOUT, hi*ORDER_FANOUT)
    if table == "payment_totals":
        return entities("members", lo, hi) + entities("payment_lines", lo*PAYMENT_FANOUT, hi*PAYMENT_FANOUT)
    if table == "summary":
        return entities("order_totals", lo, hi) + entities("payment_totals", lo, hi)
    raise ValueError(table)


def total_records(n):
    return n*(4 + ORDER_FANOUT + PAYMENT_FANOUT)


def check_design(n, k):
    if not 1 <= k <= 500 or n <= k or n > 10_000_000:
        raise ValueError("Require 1 <= fault_rows <= 500, n > fault_rows, n <= 10 million")


def outcome_ok(method, status, oracle, commits_ok, planned_ok=True):
    if not commits_ok or not planned_ok:
        return False
    if method == "native_restore":
        return status == "COMPLETED" and oracle["cardinality_ok"] and oracle["incorrect_rows"] == 1 and not oracle["legitimate_update_preserved"] and not oracle["oracle_match"]
    expected_status = "PASS" if method == "selective" else "COMPLETED"
    return status == expected_status and oracle["oracle_match"] and oracle["legitimate_update_preserved"]
