from __future__ import annotations
from src.safety.conflict_checker import current_rows


def validate_restored(spark, plan):

    keys = list(plan.key_columns)

    expected_keys = {
        change.key
        for change in plan.changes
    }

    rows = current_rows(
        spark,
        plan.target,
        keys,
        expected_keys,
    )

    # Preserve all records associated with each key.
    # A dictionary containing only one row per key
    # would silently hide duplicate records.
    bykey = {}

    for row in rows:

        key = tuple(
            row[column]
            for column in keys
        )

        bykey.setdefault(key, []).append(row)

    failures = []

    for change in plan.changes:

        matching_rows = bykey.get(change.key, [])

        # Missing records must never be confused
        # with existing records containing NULL.
        if not matching_rows:

            failures.append((
                change.key,
                change.column,
                change.before,
                {"reason": "MISSING_RECORD"},
            ))

            continue

        # Recovery requires an unambiguous record.
        if len(matching_rows) != 1:

            failures.append((
                change.key,
                change.column,
                change.before,
                {
                    "reason": "DUPLICATE_KEY",
                    "count": len(matching_rows),
                },
            ))

            continue

        actual = matching_rows[0][change.column]

        expected = change.before

        if not (
            (actual is None and expected is None)
            or actual == expected
        ):

            failures.append((
                change.key,
                change.column,
                expected,
                actual,
            ))

    return failures
