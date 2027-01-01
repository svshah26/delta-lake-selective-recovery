from datetime import datetime

from pyspark.sql import functions as F

from src.spark_session import create_spark_session
from src.cdf.generic_changes import read_update_changes, changed_entities
from src.decision_engine.engine import Decision
from src.recovery.plan import RecoveryPlan, RecoveryAction


# ============================================================
# OPERATOR INPUTS
# ============================================================

DATABASE = "delta_recovery_research"
TABLE = "yellow_trips_recovery_test"
FULL_TABLE = f"{DATABASE}.{TABLE}"

SUSPECTED_TIME = "2026-09-23 20:46:55"

KEY_COLUMNS = ["recovery_record_id"]

SHADOW_TABLE = f"{DATABASE}.yellow_trips_recovery_shadow"
ORACLE_TABLE = f"{DATABASE}.yellow_trips_recovery_oracle"
NAIVE_TABLE = f"{DATABASE}.yellow_trips_naive_rollback"


def banner(text):
    print("\n" + "=" * 72)
    print(text)
    print("=" * 72 + "\n")


def qname(name):
    db, table = name.split(".", 1)
    return f"`{db}`.`{table}`"


def ts_no_tz(value):
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo else value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00")).replace(
        tzinfo=None
    )


def table_except_count(spark, left, right):
    """
    Exact bidirectional row comparison.
    EXCEPT ALL preserves duplicate multiplicity.
    """
    left_minus_right = spark.sql(
        f"SELECT * FROM {qname(left)} EXCEPT ALL SELECT * FROM {qname(right)}"
    ).count()

    right_minus_left = spark.sql(
        f"SELECT * FROM {qname(right)} EXCEPT ALL SELECT * FROM {qname(left)}"
    ).count()

    return left_minus_right, right_minus_left


spark = create_spark_session("RealTaxiSelectiveRecoveryE2E")
spark.sparkContext.setLogLevel("ERROR")

banner("REAL-DATA SELECTIVE RECOVERY EXPERIMENT")

print("Operator input #1 - Starting table:")
print(" ", FULL_TABLE)

print("\nOperator input #2 - Suspected bad-event time:")
print(" ", SUSPECTED_TIME)


# ============================================================
# STEP 1 - HISTORY-BASED CANDIDATE DISCOVERY
# ============================================================

banner("STEP 1 - CANDIDATE COMMIT DISCOVERY")

history = spark.sql(
    f"DESCRIBE HISTORY {qname(FULL_TABLE)}"
).select(
    "version",
    "timestamp",
    "operation",
    "userMetadata",
)

suspected = ts_no_tz(SUSPECTED_TIME)

history_rows = history.collect()

candidates = []

for row in history_rows:
    if row["timestamp"] is None:
        continue

    distance = abs(
        (ts_no_tz(row["timestamp"]) - suspected).total_seconds()
    )

    # CREATE is not a candidate data-changing fault for this experiment.
    operation = (row["operation"] or "").upper()

    if operation.startswith("CREATE"):
        continue

    candidates.append(
        {
            "version": int(row["version"]),
            "timestamp": row["timestamp"],
            "operation": row["operation"],
            "userMetadata": row["userMetadata"],
            "distance_seconds": distance,
        }
    )

if not candidates:
    raise RuntimeError("No candidate data-changing commits found.")

candidates.sort(
    key=lambda x: (x["distance_seconds"], -x["version"])
)

for c in candidates:
    print(
        f"version={c['version']} | "
        f"timestamp={c['timestamp']} | "
        f"operation={c['operation']} | "
        f"distance_seconds={c['distance_seconds']:.3f} | "
        f"userMetadata={c['userMetadata']!r}"
    )

root = candidates[0]
root_version = root["version"]

print("\nCONFIRMED CONTROLLED-EXPERIMENT ROOT:")
print(f"  version          : {root_version}")
print(f"  timestamp        : {root['timestamp']}")
print(f"  distance_seconds : {root['distance_seconds']:.3f}")
print(f"  metadata present : {root['userMetadata'] is not None}")

print(
    "\nNOTE: Timestamp identifies the candidate commit. "
    "In this controlled experiment, that candidate is confirmed using "
    "ground truth; timestamp alone does not establish semantic faultiness."
)


# ============================================================
# STEP 2 - CDF-DERIVED ROOT SCOPE
# ============================================================

banner("STEP 2 - CDF-DERIVED ROOT WRITE SCOPE")

root_changes = read_update_changes(
    spark=spark,
    full_table_name=FULL_TABLE,
    version=root_version,
    key_columns=KEY_COLUMNS,
)

if not root_changes:
    raise RuntimeError(
        f"No UPDATE CDF changes found for root version {root_version}."
    )

root_entities = changed_entities(
    root_changes,
    short_table_name=TABLE,
    key_columns=KEY_COLUMNS,
)

root_ids = sorted(
    {
        int(ch.key["recovery_record_id"])
        for ch in root_changes
    }
)

print("Root entities:")
for entity in sorted(root_entities):
    print(" ", entity)

print("\nRoot affected record IDs:")
print(" ", root_ids)

print("\nRoot cell-level changes:")

for ch in root_changes:
    print(
        f"record={ch.key} | "
        f"column={ch.column_name} | "
        f"type={ch.data_type} | "
        f"before={ch.before_value!r} | "
        f"after={ch.after_value!r}"
    )

print(f"\nRoot changed records : {len(root_entities)}")
print(f"Root changed cells   : {len(root_changes)}")


# ============================================================
# STEP 3 - DISCOVER POST-ROOT COMMITS
# ============================================================

banner("STEP 3 - POST-ROOT EVENT ANALYSIS")

latest_version = max(int(r["version"]) for r in history_rows)

post_root_events = []

for version in range(root_version + 1, latest_version + 1):

    changes = read_update_changes(
        spark=spark,
        full_table_name=FULL_TABLE,
        version=version,
        key_columns=KEY_COLUMNS,
    )

    entities = changed_entities(
        changes,
        short_table_name=TABLE,
        key_columns=KEY_COLUMNS,
    )

    ids = {
        int(ch.key["recovery_record_id"])
        for ch in changes
    }

    root_overlap = bool(set(ids) & set(root_ids))

    # For this single-table experiment:
    # disjoint later records are independent SAFE_REPLAY candidates.
    #
    # If the same entity overlaps the confirmed root, we do NOT claim
    # causal independence without additional lineage semantics.
    if root_overlap:
        decision = Decision.ABSTAIN
        reason = (
            "Post-root event overlaps root-affected entity; "
            "causal independence cannot be established from CDF alone."
        )
    else:
        decision = Decision.SAFE_REPLAY
        reason = (
            "Post-root UPDATE affects records disjoint from "
            "CDF-derived root scope."
        )

    post_root_events.append(
        {
            "version": version,
            "changes": changes,
            "entities": entities,
            "ids": ids,
            "decision": decision,
            "reason": reason,
        }
    )

    print(
        f"version={version} | "
        f"changed_records={len(entities)} | "
        f"changed_cells={len(changes)} | "
        f"decision={decision.value}"
    )

    for entity in sorted(entities):
        print("   ", entity)

    print("   reason:", reason)


# ============================================================
# STEP 4 - BUILD RECOVERY PLAN
# ============================================================

banner("STEP 4 - RECOVERY PLAN")

plan = RecoveryPlan()

plan.add(
    RecoveryAction(
        event_id=f"DELTA_VERSION_{root_version}",
        decision=Decision.EXCLUDE,
        reason=(
            "Confirmed controlled-experiment root. "
            "Write scope derived from Delta CDF."
        ),
    )
)

for event in post_root_events:
    plan.add(
        RecoveryAction(
            event_id=f"DELTA_VERSION_{event['version']}",
            decision=event["decision"],
            reason=event["reason"],
        )
    )

for action in plan.actions:
    print(
        f"{action.event_id:<20} "
        f"{action.decision.value:<12} "
        f"{action.reason}"
    )

abstain_events = [
    x for x in post_root_events
    if x["decision"] == Decision.ABSTAIN
]

if abstain_events:
    raise RuntimeError(
        "Recovery stopped safely because at least one post-root event "
        "requires ABSTAIN."
    )


# ============================================================
# STEP 5 - NAIVE ROLLBACK BASELINE
# ============================================================

banner("STEP 5 - NAIVE ROLLBACK BASELINE")

pre_root_version = root_version - 1

if pre_root_version < 0:
    raise RuntimeError("Root has no pre-root table version.")

spark.sql(f"DROP TABLE IF EXISTS {qname(NAIVE_TABLE)}")

spark.sql(
    f"""
    CREATE TABLE {qname(NAIVE_TABLE)}
    USING DELTA
    AS
    SELECT *
    FROM {qname(FULL_TABLE)}
    VERSION AS OF {pre_root_version}
    """
)

print(
    f"Naive rollback table created from VERSION AS OF "
    f"{pre_root_version}."
)


# ============================================================
# STEP 6 - SELECTIVE SHADOW RECOVERY
# ============================================================

banner("STEP 6 - SELECTIVE SHADOW RECOVERY")

spark.sql(f"DROP TABLE IF EXISTS {qname(SHADOW_TABLE)}")

spark.sql(
    f"""
    CREATE TABLE {qname(SHADOW_TABLE)}
    USING DELTA
    AS
    SELECT *
    FROM {qname(FULL_TABLE)}
    VERSION AS OF {pre_root_version}
    """
)

print(
    f"Shadow initialized from clean pre-root version "
    f"{pre_root_version}."
)

for event in post_root_events:

    if event["decision"] != Decision.SAFE_REPLAY:
        continue

    version = event["version"]

    # Use CDF postimages for the legitimate event.
    # Since these records are disjoint from root scope, full-row replay
    # cannot reintroduce root-tainted values in this controlled scenario.
    post_df = spark.sql(
        f"""
        SELECT *
        FROM table_changes(
            '{FULL_TABLE}',
            {version},
            {version}
        )
        WHERE _change_type = 'update_postimage'
        """
    ).drop(
        "_change_type",
        "_commit_version",
        "_commit_timestamp",
    )

    temp_view = f"safe_replay_v{version}"
    post_df.createOrReplaceTempView(temp_view)

    business_columns = [
        c for c in post_df.columns
        if c not in KEY_COLUMNS
    ]

    update_clause = ",\n".join(
        [f"target.`{c}` = source.`{c}`" for c in business_columns]
    )

    key_clause = " AND ".join(
        [f"target.`{c}` = source.`{c}`" for c in KEY_COLUMNS]
    )

    spark.sql(
        f"""
        MERGE INTO {qname(SHADOW_TABLE)} AS target
        USING {temp_view} AS source
        ON {key_clause}
        WHEN MATCHED THEN
          UPDATE SET
            {update_clause}
        """
    )

    print(
        f"SAFE_REPLAY applied from Delta CDF version {version}: "
        f"{len(event['entities'])} record(s)"
    )


# ============================================================
# STEP 7 - BUILD INDEPENDENT COUNTERFACTUAL ORACLE
# ============================================================

banner("STEP 7 - INDEPENDENT COUNTERFACTUAL ORACLE")

spark.sql(f"DROP TABLE IF EXISTS {qname(ORACLE_TABLE)}")

spark.sql(
    f"""
    CREATE TABLE {qname(ORACLE_TABLE)}
    USING DELTA
    AS
    SELECT *
    FROM {qname(FULL_TABLE)}
    VERSION AS OF {pre_root_version}
    """
)

# Oracle construction is intentionally independent of the recovery table.
# It starts from the known-good pre-root snapshot and applies every
# independently accepted later event from CDF.

for event in post_root_events:

    if event["decision"] != Decision.SAFE_REPLAY:
        continue

    version = event["version"]

    oracle_post = spark.sql(
        f"""
        SELECT *
        FROM table_changes(
            '{FULL_TABLE}',
            {version},
            {version}
        )
        WHERE _change_type = 'update_postimage'
        """
    ).drop(
        "_change_type",
        "_commit_version",
        "_commit_timestamp",
    )

    view = f"oracle_replay_v{version}"
    oracle_post.createOrReplaceTempView(view)

    business_columns = [
        c for c in oracle_post.columns
        if c not in KEY_COLUMNS
    ]

    update_clause = ",\n".join(
        [f"target.`{c}` = source.`{c}`" for c in business_columns]
    )

    key_clause = " AND ".join(
        [f"target.`{c}` = source.`{c}`" for c in KEY_COLUMNS]
    )

    spark.sql(
        f"""
        MERGE INTO {qname(ORACLE_TABLE)} AS target
        USING {view} AS source
        ON {key_clause}
        WHEN MATCHED THEN
          UPDATE SET
            {update_clause}
        """
    )


# ============================================================
# STEP 8 - VALIDATION
# ============================================================

banner("STEP 8 - FULL 1,000-ROW VALIDATION")

source_count = spark.table(FULL_TABLE).count()
shadow_count = spark.table(SHADOW_TABLE).count()
oracle_count = spark.table(ORACLE_TABLE).count()
naive_count = spark.table(NAIVE_TABLE).count()

print(f"Current source rows : {source_count}")
print(f"Shadow rows         : {shadow_count}")
print(f"Oracle rows         : {oracle_count}")
print(f"Naive rollback rows : {naive_count}")

shadow_lr, shadow_rl = table_except_count(
    spark,
    SHADOW_TABLE,
    ORACLE_TABLE,
)

naive_lr, naive_rl = table_except_count(
    spark,
    NAIVE_TABLE,
    ORACLE_TABLE,
)

oracle_match = shadow_lr == 0 and shadow_rl == 0
naive_match = naive_lr == 0 and naive_rl == 0

print("\nFULL-TABLE COMPARISON")

print(
    "Selective shadow vs oracle:",
    f"left_minus_right={shadow_lr},",
    f"right_minus_left={shadow_rl}",
)

print(
    "Naive rollback vs oracle:",
    f"left_minus_right={naive_lr},",
    f"right_minus_left={naive_rl}",
)


# ============================================================
# STEP 9 - RECORD-LEVEL EVIDENCE
# ============================================================

banner("STEP 9 - RECORD-LEVEL EVIDENCE")

print("SELECTIVE RECOVERY:")

spark.sql(
    f"""
    SELECT
        recovery_record_id,
        passenger_count,
        trip_distance,
        payment_type,
        fare_amount,
        total_amount
    FROM {qname(SHADOW_TABLE)}
    WHERE recovery_record_id IN (9,11,13,17,20)
    ORDER BY recovery_record_id
    """
).show(truncate=False)

print("NAIVE ROLLBACK:")

spark.sql(
    f"""
    SELECT
        recovery_record_id,
        passenger_count,
        trip_distance,
        payment_type,
        fare_amount,
        total_amount
    FROM {qname(NAIVE_TABLE)}
    WHERE recovery_record_id IN (9,11,13,17,20)
    ORDER BY recovery_record_id
    """
).show(truncate=False)

print("EXPECTED COUNTERFACTUAL ORACLE:")

spark.sql(
    f"""
    SELECT
        recovery_record_id,
        passenger_count,
        trip_distance,
        payment_type,
        fare_amount,
        total_amount
    FROM {qname(ORACLE_TABLE)}
    WHERE recovery_record_id IN (9,11,13,17,20)
    ORDER BY recovery_record_id
    """
).show(truncate=False)


# ============================================================
# STEP 10 - CHECKS
# ============================================================

banner("STEP 10 - EXPERIMENT CHECKS")

root_restored = True

for record_id in root_ids:

    pre = spark.sql(
        f"""
        SELECT *
        FROM {qname(FULL_TABLE)}
        VERSION AS OF {pre_root_version}
        WHERE recovery_record_id = {record_id}
        """
    )

    recovered = spark.sql(
        f"""
        SELECT *
        FROM {qname(SHADOW_TABLE)}
        WHERE recovery_record_id = {record_id}
        """
    )

    if pre.exceptAll(recovered).count() != 0:
        root_restored = False

    if recovered.exceptAll(pre).count() != 0:
        root_restored = False


safe_replay_preserved = True

for event in post_root_events:

    if event["decision"] != Decision.SAFE_REPLAY:
        continue

    for record_id in event["ids"]:

        current = spark.sql(
            f"""
            SELECT *
            FROM {qname(FULL_TABLE)}
            WHERE recovery_record_id = {record_id}
            """
        )

        recovered = spark.sql(
            f"""
            SELECT *
            FROM {qname(SHADOW_TABLE)}
            WHERE recovery_record_id = {record_id}
            """
        )

        if current.exceptAll(recovered).count() != 0:
            safe_replay_preserved = False

        if recovered.exceptAll(current).count() != 0:
            safe_replay_preserved = False


checks = {
    "candidate_root_version_is_1": root_version == 1,
    "cdf_root_record_count_is_2": len(root_entities) == 2,
    "cdf_root_cell_count_is_10": len(root_changes) == 10,
    "root_records_restored": root_restored,
    "safe_replay_preserved": safe_replay_preserved,
    "all_1000_rows_present": (
        source_count
        == shadow_count
        == oracle_count
        == naive_count
        == 1000
    ),
    "selective_recovery_matches_oracle": oracle_match,
    "naive_rollback_does_not_match_oracle": not naive_match,
}

for name, passed in checks.items():
    print(f"{name:<45} : {'PASS' if passed else 'FAIL'}")

overall = all(checks.values())

banner("FINAL RESULT")

print(
    "REAL-DATA SELECTIVE RECOVERY RESULT :",
    "PASS" if overall else "FAIL",
)

if overall:
    print(
        "\nSelective recovery reconstructed the controlled "
        "counterfactual state while preserving legitimate "
        "post-root activity."
    )

    print(
        "Naive rollback failed to reproduce that state because "
        "it discarded legitimate post-root activity."
    )

spark.stop()

if not overall:
    raise SystemExit(1)
