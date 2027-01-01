from __future__ import annotations
from dataclasses import dataclass
from typing import Any
from src.cdf.cdf_reader import read_version

META={"_change_type","_commit_version","_commit_timestamp"}
@dataclass(frozen=True)
class CellChange:
    key: tuple
    column: str
    data_type: str
    before: Any
    after: Any

@dataclass
class ChangeSet:
    target: Any
    version: int
    key_columns: tuple[str,...]
    changes: list[CellChange]
    unsupported_types: set[str]

    @property
    def changed_keys(self): return {x.key for x in self.changes}
    @property
    def changed_columns(self): return {x.column for x in self.changes}



def discover_update_changes(
    spark,
    target,
    version: int,
    key_columns: list[str],
    max_rows=10000,
):

    # Validate recovery configuration.
    if not key_columns:
        raise ValueError(
            "ABSTAIN: Recovery key columns are required"
        )

    if len(set(key_columns)) != len(key_columns):
        raise ValueError(
            "ABSTAIN: Duplicate recovery key columns"
        )

    if (
        type(max_rows) is not int
        or max_rows <= 0
        or max_rows > 1073741823
    ):
        raise ValueError(
            "ABSTAIN: Invalid CDF max_rows threshold"
        )

    df = read_version(spark, target, version)

    # Each updated record requires one preimage
    # and one postimage. Read one additional row
    # to detect a threshold violation.
    collection_limit = (max_rows * 2) + 1

    rows = df.limit(collection_limit).collect()

    if len(rows) > max_rows * 2:
        raise ValueError(
            "ABSTAIN: CDF safety threshold exceeded: "
            f"more than {max_rows * 2} CDF rows"
        )

    types = {
        row["_change_type"]
        for row in rows
    }

    expected_types = {
        "update_preimage",
        "update_postimage",
    }

    unsupported = types - expected_types

    if unsupported:
        return ChangeSet(
            target,
            version,
            tuple(key_columns),
            [],
            unsupported,
        )

    if not expected_types <= types:
        return ChangeSet(
            target,
            version,
            tuple(key_columns),
            [],
            types,
        )

    cols = [
        field.name
        for field in df.schema.fields
        if field.name not in META
    ]

    missing = [
        column for column in key_columns
        if column not in cols
    ]

    if missing:
        raise ValueError(
            f"ABSTAIN: Missing key columns: {missing}"
        )

    business = [
        column for column in cols
        if column not in key_columns
    ]

    pre = {}
    post = {}

    for row in rows:

        key = tuple(
            row[column]
            for column in key_columns
        )

        if any(value is None for value in key):
            raise ValueError(
                "ABSTAIN: NULL recovery key detected"
            )

        change_type = row["_change_type"]

        if change_type == "update_preimage":

            if key in pre:
                raise ValueError(
                    f"ABSTAIN: Duplicate CDF preimage "
                    f"for key {key}"
                )

            pre[key] = row

        elif change_type == "update_postimage":

            if key in post:
                raise ValueError(
                    f"ABSTAIN: Duplicate CDF postimage "
                    f"for key {key}"
                )

            post[key] = row

    if set(pre) != set(post):
        raise ValueError(
            "ABSTAIN: CDF pre/post key mismatch"
        )

    if len(pre) > max_rows:
        raise ValueError(
            "ABSTAIN: Changed-record threshold exceeded"
        )

    schema = {
        field.name: field.dataType.simpleString()
        for field in df.schema.fields
    }

    changes = []

    for key in pre:

        for column in business:

            before = pre[key][column]
            after = post[key][column]

            if not (
                (before is None and after is None)
                or before == after
            ):

                changes.append(
                    CellChange(
                        key,
                        column,
                        schema[column],
                        before,
                        after,
                    )
                )

    return ChangeSet(
        target,
        version,
        tuple(key_columns),
        changes,
        set(),
    )
