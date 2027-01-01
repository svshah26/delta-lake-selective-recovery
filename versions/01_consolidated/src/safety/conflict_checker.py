from __future__ import annotations
from pyspark.sql import functions as F

def _key_filter(keys, key_columns):
    if not key_columns or len(set(key_columns)) != len(key_columns):
        raise ValueError("ABSTAIN: Invalid key configuration")
    if any(len(k) != len(key_columns) or any(v is None for v in k) for k in keys):
        raise ValueError("ABSTAIN: Invalid or NULL recovery key")
    if len(key_columns) == 1:
        return F.col(key_columns[0]).isin([k[0] for k in keys])
    # Balanced OR tree avoids extreme expression depth for composite keys.
    from functools import reduce
    from operator import and_, or_
    expressions = [
        reduce(and_, [F.col(c).eqNullSafe(F.lit(v)) for c, v in zip(key_columns, k)])
        for k in keys
    ]
    while len(expressions) > 1:
        expressions = [expressions[i] | expressions[i+1] if i+1 < len(expressions)
                       else expressions[i] for i in range(0, len(expressions), 2)]
    return expressions[0]


def current_rows(spark, target, key_columns, keys):
    """Collect at most one row per expected key plus a sentinel."""
    keys = set(keys)
    if not keys:
        return []
    df = spark.table(target.identifier) if target.kind == "table" else spark.read.format("delta").load(target.identifier)
    rows = df.where(_key_filter(keys, key_columns)).limit(len(keys) + 1).collect()
    if len(rows) > len(keys):
        raise ValueError("ABSTAIN: Duplicate current recovery key or excess matching rows")
    seen = set()
    for row in rows:
        key = tuple(row[c] for c in key_columns)
        if key in seen or key not in keys:
            raise ValueError("ABSTAIN: Duplicate or unexpected current recovery key")
        seen.add(key)
    return rows


from delta.tables import DeltaTable


MAX_LATER_CDF_ROWS = 100_000


def _later_cdf_rows(spark, changeset):
    """Read bounded post-root CDF evidence for affected keys."""
    target = changeset.target
    keys = list(changeset.key_columns)

    try:
        dt = (
            DeltaTable.forName(spark, target.identifier)
            if target.kind == "table"
            else DeltaTable.forPath(spark, target.identifier)
        )

        latest = int(dt.history(1).select("version").first()[0])
        root = int(changeset.version)

        if latest < root:
            raise ValueError("Current version precedes root version")

        if latest == root:
            return []

        start = root + 1

        if target.kind == "table":
            name = target.identifier.replace("'", "''")
            df = spark.sql(
                f"SELECT * FROM table_changes("
                f"'{name}', {start}, {latest})"
            )
        else:
            df = (
                spark.read.format("delta")
                .option("readChangeFeed", "true")
                .option("startingVersion", start)
                .option("endingVersion", latest)
                .load(target.identifier)
            )

        if any(
            value is None
            for key in changeset.changed_keys
            for value in key
        ):
            raise ValueError("Root keys must not contain NULL")

        if not changeset.changed_keys:
            return []
        df = df.where(_key_filter(changeset.changed_keys, keys))

        columns = list(dict.fromkeys(
            keys
            + [change.column for change in changeset.changes]
            + ["_commit_version", "_change_type"]
        ))

        rows = (
            df.select(*columns)
            .limit(MAX_LATER_CDF_ROWS + 1)
            .collect()
        )

        if len(rows) > MAX_LATER_CDF_ROWS:
            raise ValueError(
                "Post-root CDF safety threshold exceeded"
            )

        return rows

    except Exception as exc:
        raise ValueError(
            f"ABSTAIN: Later CDF evidence unavailable "
            f"or unsafe: {exc}"
        ) from exc


def find_same_cell_conflicts(spark, changeset):
    if not changeset.changes:
        return []

    keys = list(changeset.key_columns)
    conflicts = set()

    # 1. Validate current affected records.
    rows = current_rows(
        spark,
        changeset.target,
        keys,
        changeset.changed_keys,
    )

    bykey = {}

    for row in rows:
        key = tuple(row[c] for c in keys)

        if key in bykey:
            raise ValueError(
                "ABSTAIN: Duplicate current recovery key"
            )

        bykey[key] = row

    for change in changeset.changes:
        row = bykey.get(change.key)

        if row is None or row[change.column] != change.after:
            conflicts.add((change.key, change.column))

    # 2. Examine historical changes after the root.
    later_rows = _later_cdf_rows(spark, changeset)
    changed_columns = {}

    for change in changeset.changes:
        changed_columns.setdefault(
            change.key, set()
        ).add(change.column)

    groups = {}

    for row in later_rows:
        key = tuple(row[c] for c in keys)

        if key not in changed_columns:
            continue

        version = int(row["_commit_version"])
        change_type = row["_change_type"]

        if change_type in {"insert", "delete"}:
            for column in changed_columns[key]:
                conflicts.add((key, column))
            continue

        if change_type not in {
            "update_preimage", "update_postimage"
        }:
            raise ValueError(
                "ABSTAIN: Unsupported historical CDF pattern"
            )

        group = groups.setdefault((version, key), {})

        if change_type in group:
            raise ValueError(
                "ABSTAIN: Duplicate historical CDF image"
            )

        group[change_type] = row

    # 3. Compare each version's preimage and postimage.
    for (version, key), group in groups.items():
        if set(group) != {
            "update_preimage", "update_postimage"
        }:
            raise ValueError(
                f"ABSTAIN: Incomplete CDF pair at V{version}"
            )

        before = group["update_preimage"]
        after = group["update_postimage"]

        for column in changed_columns[key]:
            if before[column] != after[column]:
                conflicts.add((key, column))

    # 4. Return only conflicting root-affected cells.
    return [
        change
        for change in changeset.changes
        if (change.key, change.column) in conflicts
    ]
