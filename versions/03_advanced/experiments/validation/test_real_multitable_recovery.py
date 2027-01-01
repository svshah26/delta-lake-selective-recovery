import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from src.framework.framework import SelectiveRecoveryFramework
from src.safety.deployment import DeploymentProfile
from src.recovery.rule_registry import RuleRegistry
from src.recovery.provenance import recovery_commit_metadata


OUTPUT = Path(
    "results/phase1_safety/real_multitable_recovery.json"
)

TABLES = ["members", "orders", "payments", "summary"]
DB = "phase16_" + uuid4().hex[:12]

M, O, P, S = [f"{DB}.{t}" for t in TABLES]

CHECKS = {}
EVIDENCE = {}


def check(name, condition):
    CHECKS[name] = bool(condition)
    print(f"{name}: {'PASS' if condition else 'FAIL'}")

    if not condition:
        raise AssertionError(name)


def run_sql(spark, sql, metadata=None):
    with recovery_commit_metadata(spark, metadata):
        spark.sql(sql).collect()


def metadata(event_id, actor, reads, writes, rule):
    return (
        f"event_id={event_id};"
        f"deployment_id=DEP_001;"
        f"actor={actor};"
        f"lineage_status=complete;"
        f"read_set={reads};"
        f"write_set={writes};"
        f"rule={rule}"
    )


def snapshot(spark):
    return {
        t: sorted(
            [list(row) for row in spark.table(f"{DB}.{t}").collect()]
        )
        for t in TABLES
    }


def versions(spark):
    return {
        t: int(
            DeltaTable.forName(spark, f"{DB}.{t}")
            .history(1).select("version").first()[0]
        )
        for t in TABLES
    }


def scalar(spark, query):
    rows = spark.sql(query).collect()

    if len(rows) != 1:
        raise ValueError("Expected exactly one record")

    return rows[0][0]


def create_tables(spark):
    spark.sql(f"CREATE DATABASE {DB}")

    statements = [
        f"""
        CREATE TABLE {M}
        USING DELTA
        TBLPROPERTIES (delta.enableChangeDataFeed=true)
        AS SELECT * FROM VALUES
        ('M001', 'ACTIVE', 'STANDARD'),
        ('M002', 'ACTIVE', 'PREMIUM')
        AS t(member_id, status, tier)
        """,

        f"""
        CREATE TABLE {O}
        USING DELTA
        TBLPROPERTIES (delta.enableChangeDataFeed=true)
        AS SELECT * FROM VALUES
        ('O001', 'M001', 'READY'),
        ('O002', 'M002', 'READY')
        AS t(order_id, member_id, order_status)
        """,

        f"""
        CREATE TABLE {P}
        USING DELTA
        TBLPROPERTIES (delta.enableChangeDataFeed=true)
        AS SELECT * FROM VALUES
        ('P001', 'O001', 'CLEARED'),
        ('P002', 'O002', 'CLEARED')
        AS t(payment_id, order_id, payment_status)
        """,

        f"""
        CREATE TABLE {S}
        USING DELTA
        TBLPROPERTIES (delta.enableChangeDataFeed=true)
        AS SELECT * FROM VALUES
        ('S001', 'M001', 'GOOD'),
        ('S002', 'M002', 'GOOD')
        AS t(summary_id, member_id, summary_status)
        """,
    ]

    for statement in statements:
        run_sql(spark, statement)


def inject_incident(spark):
    run_sql(
        spark,
        f"""
        UPDATE {M}
        SET status='SUSPENDED', tier='BASIC'
        WHERE member_id='M002'
        """,
        metadata(
            "ROOT_001", "pipeline",
            "members:M002", "members:M002",
            "faulty_member_update"
        ),
    )

    root_history = (
        DeltaTable.forName(spark, M)
        .history(1).first()
    )

    root_time = root_history["timestamp"]
    root_version = int(root_history["version"])

    # Legitimate independent post-fault transaction.
    run_sql(
        spark,
        f"UPDATE {M} SET tier='VIP' WHERE member_id='M001'",
        metadata(
            "SAFE_001", "business",
            "members:M001", "members:M001",
            "legitimate_tier_update"
        ),
    )

    run_sql(
        spark,
        f"""
        UPDATE {O}
        SET order_status='BLOCKED'
        WHERE order_id='O002'
        """,
        metadata(
            "DEP_001", "application",
            "members:M002", "orders:O002",
            "order_rule"
        ),
    )

    run_sql(
        spark,
        f"""
        UPDATE {P}
        SET payment_status='HOLD'
        WHERE payment_id='P002'
        """,
        metadata(
            "DEP_002", "application",
            "orders:O002", "payments:P002",
            "payment_rule"
        ),
    )

    run_sql(
        spark,
        f"""
        UPDATE {S}
        SET summary_status='ATTENTION'
        WHERE summary_id='S002'
        """,
        metadata(
            "DEP_003", "application",
            "members:M002,payments:P002",
            "summary:S002", "summary_rule"
        ),
    )

    return root_time, root_version


def recompute_order(spark):
    status = scalar(
        spark,
        f"SELECT status FROM {M} WHERE member_id='M002'"
    )

    value = "READY" if status == "ACTIVE" else "BLOCKED"

    spark.sql(
        f"""
        UPDATE {O} SET order_status='{value}'
        WHERE order_id='O002'
        """
    ).collect()


def recompute_payment(spark):
    status = scalar(
        spark,
        f"SELECT order_status FROM {O} WHERE order_id='O002'"
    )

    value = "CLEARED" if status == "READY" else "HOLD"

    spark.sql(
        f"""
        UPDATE {P} SET payment_status='{value}'
        WHERE payment_id='P002'
        """
    ).collect()


def recompute_summary(spark):
    member = scalar(
        spark,
        f"SELECT status FROM {M} WHERE member_id='M002'"
    )

    payment = scalar(
        spark,
        f"""
        SELECT payment_status FROM {P}
        WHERE payment_id='P002'
        """
    )

    value = (
        "GOOD"
        if member == "ACTIVE" and payment == "CLEARED"
        else "ATTENTION"
    )

    spark.sql(
        f"""
        UPDATE {S} SET summary_status='{value}'
        WHERE summary_id='S002'
        """
    ).collect()


def validate_order(spark, action):
    return scalar(
        spark,
        f"SELECT order_status FROM {O} WHERE order_id='O002'"
    ) == "READY"


def validate_payment(spark, action):
    return scalar(
        spark,
        f"""
        SELECT payment_status FROM {P}
        WHERE payment_id='P002'
        """
    ) == "CLEARED"


def validate_summary(spark, action):
    return scalar(
        spark,
        f"""
        SELECT summary_status FROM {S}
        WHERE summary_id='S002'
        """
    ) == "GOOD"


def main(spark):

    create_tables(spark)

    EVIDENCE["baseline"] = snapshot(spark)

    root_time, root_version = inject_incident(spark)

    EVIDENCE["root_version"] = root_version

    corrupted = snapshot(spark)
    before_versions = versions(spark)

    EVIDENCE["corrupted_state"] = corrupted
    EVIDENCE["versions_before"] = before_versions

    check(
        "fault_injection_confirmed",
        corrupted["members"][1] == ["M002", "SUSPENDED", "BASIC"]
        and corrupted["orders"][1][2] == "BLOCKED"
        and corrupted["payments"][1][2] == "HOLD"
        and corrupted["summary"][1][2] == "ATTENTION",
    )

    registry = RuleRegistry()

    registry.register("order_rule", recompute_order)
    registry.register("payment_rule", recompute_payment)
    registry.register("summary_rule", recompute_summary)

    registry.register_validator("order_rule", validate_order)
    registry.register_validator("payment_rule", validate_payment)

    framework = SelectiveRecoveryFramework(
        spark,
        default_key_columns=("member_id",),
    )

    arguments = dict(
        database=DB,
        starting_table="members",
        estimated_fault_time=root_time,
        tables=TABLES,
        registry=registry,
        root_event_id="ROOT_001",
        root_key_columns=("member_id",),
        deployment_profile=DeploymentProfile("isolated_synthetic"),
        require_approval=False,
    )

    # ==================================================
    # CASE 1: Missing mandatory validator
    # ==================================================

    print("\nCASE 1: MISSING VALIDATOR")

    missing = framework.causal_recover(
        **arguments,
        dry_run=False,
    )

    EVIDENCE["missing_validator"] = missing

    check(
        "missing_validator_abstains",
        missing["status"] == "ABSTAIN"
        and "validator" in str(missing).lower(),
    )

    check(
        "missing_validator_no_mutation",
        versions(spark) == before_versions
        and snapshot(spark) == corrupted,
    )

    registry.register_validator(
        "summary_rule", validate_summary
    )

    # ==================================================
    # CASE 2: Read-only preview
    # ==================================================

    print("\nCASE 2: DRY RUN")

    preview = framework.causal_recover(
        **arguments,
        dry_run=True,
    )

    EVIDENCE["preview"] = preview

    check(
        "preview_ready",
        preview["status"] == "PREVIEW"
        and preview["execution_ready"],
    )

    check(
        "preview_no_mutation",
        versions(spark) == before_versions
        and snapshot(spark) == corrupted,
    )

    # ==================================================
    # CASE 3: Actual recovery
    # ==================================================

    print("\nCASE 3: LIVE SYNTHETIC RECOVERY")

    started = perf_counter()

    result = framework.causal_recover(
        **arguments,
        dry_run=False,
    )

    EVIDENCE["recovery_wall_seconds"] = (
        perf_counter() - started
    )

    EVIDENCE["execution_result"] = result

    check(
        "framework_reports_pass",
        result["status"] == "PASS",
    )

    check(
        "correct_execution_order",
        result["executed_events"] == [
            "ROOT_001",
            "DEP_001",
            "DEP_002",
            "DEP_003",
        ],
    )

    final = snapshot(spark)

    # Independently defined expected final data.
    expected = {
        "members": [
            ["M001", "ACTIVE", "VIP"],
            ["M002", "ACTIVE", "PREMIUM"],
        ],
        "orders": [
            ["O001", "M001", "READY"],
            ["O002", "M002", "READY"],
        ],
        "payments": [
            ["P001", "O001", "CLEARED"],
            ["P002", "O002", "CLEARED"],
        ],
        "summary": [
            ["S001", "M001", "GOOD"],
            ["S002", "M002", "GOOD"],
        ],
    }

    EVIDENCE["expected_state"] = expected
    EVIDENCE["final_state"] = final

    check(
        "root_restored_exactly",
        final["members"][1] == expected["members"][1],
    )

    check(
        "independent_transaction_preserved",
        final["members"][0] == expected["members"][0],
    )

    check(
        "orders_correct",
        final["orders"] == expected["orders"],
    )

    check(
        "payments_correct",
        final["payments"] == expected["payments"],
    )

    check(
        "summary_correct",
        final["summary"] == expected["summary"],
    )

    check(
        "complete_data_oracle_match",
        final == expected,
    )

    after_versions = versions(spark)

    EVIDENCE["versions_after"] = after_versions

    check(
        "one_recovery_commit_per_table",
        all(
            after_versions[t] == before_versions[t] + 1
            for t in TABLES
        ),
    )

    provenance = {}

    for table in TABLES:
        history = (
            DeltaTable.forName(spark, f"{DB}.{table}")
            .history(1).first()
        )

        provenance[table] = history["userMetadata"]

    EVIDENCE["recovery_provenance"] = provenance

    check(
        "structured_recovery_provenance",
        all(
            value
            and "actor=recovery" in value
            and f"run_id={result['run_id']}" in value
            for value in provenance.values()
        ),
    )

    check(
        "no_validation_failures",
        not result["validation_failures"],
    )


if __name__ == "__main__":

    report = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "experiment": "phase1_6_real_multitable_recovery",
        "database": DB,
        "checks": CHECKS,
        "evidence": EVIDENCE,
        "result": "FAIL",
    }

    try:
        with TemporaryDirectory(prefix="delta_phase16_") as temp:

            builder = (
                SparkSession.builder
                .appName("Phase16RealMultitableRecovery")
                .master("local[4]")
                .config(
                    "spark.sql.extensions",
                    "io.delta.sql.DeltaSparkSessionExtension",
                )
                .config(
                    "spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog",
                )
                .config(
                    "spark.sql.catalogImplementation",
                    "in-memory",
                )
                .config(
                    "spark.sql.warehouse.dir",
                    Path(temp).as_uri(),
                )
                .config("spark.sql.shuffle.partitions", "4")
                .config("spark.ui.enabled", "false")
                .config("spark.ui.showConsoleProgress", "false")
            )

            spark = configure_spark_with_delta_pip(
                builder
            ).getOrCreate()

            try:
                spark.sparkContext.setLogLevel("WARN")

                report["spark_version"] = spark.version

                main(spark)

                report["result"] = "PASS"

            finally:
                spark.stop()

    except Exception as exc:
        report["error"] = str(exc)
        raise

    finally:
        OUTPUT.parent.mkdir(parents=True, exist_ok=True)

        OUTPUT.write_text(
            json.dumps(report, indent=2, default=str)
        )

        print("\n" + "=" * 60)
        print("PHASE 1.6 INTEGRATION RESULT")
        print("=" * 60)

        for name, passed in CHECKS.items():
            print(f"{name}: {'PASS' if passed else 'FAIL'}")

        print("\nFINAL RESULT:", report["result"])
        print("Evidence saved:", OUTPUT)

