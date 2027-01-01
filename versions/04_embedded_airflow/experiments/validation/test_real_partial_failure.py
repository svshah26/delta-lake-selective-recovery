import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

import test_real_multitable_recovery as base

from src.framework.framework import SelectiveRecoveryFramework
from src.safety.deployment import DeploymentProfile
from src.recovery.rule_registry import RuleRegistry


OUTPUT = Path(
    "results/phase1_safety/real_partial_failure.json"
)


def incorrect_payment_rule(spark):
    # Deliberately inject an incorrect recomputation result.
    # This mutation affects only our synthetic test database.
    spark.sql(
        f"""
        UPDATE {base.P}
        SET payment_status='INVALID'
        WHERE payment_id='P002'
        """
    ).collect()


def main(spark, report):

    base.create_tables(spark)

    root_time, root_version = base.inject_incident(spark)

    before = base.snapshot(spark)
    versions_before = base.versions(spark)

    registry = RuleRegistry()

    registry.register(
        "order_rule", base.recompute_order
    )

    registry.register(
        "payment_rule", incorrect_payment_rule
    )

    registry.register(
        "summary_rule", base.recompute_summary
    )

    registry.register_validator(
        "order_rule", base.validate_order
    )

    registry.register_validator(
        "payment_rule", base.validate_payment
    )

    registry.register_validator(
        "summary_rule", base.validate_summary
    )

    framework = SelectiveRecoveryFramework(
        spark,
        default_key_columns=("member_id",),
    )

    result = framework.causal_recover(
        database=base.DB,
        starting_table="members",
        estimated_fault_time=root_time,
        tables=base.TABLES,
        registry=registry,
        root_event_id="ROOT_001",
        root_key_columns=("member_id",),
        deployment_profile=DeploymentProfile("isolated_synthetic"),
        require_approval=False,
        dry_run=False,
    )

    after = base.snapshot(spark)
    versions_after = base.versions(spark)

    checks = {
        "partial_failure_reported":
            result["status"] == "PARTIAL_OR_UNKNOWN",

        "root_successfully_restored":
            after["members"][1] ==
            ["M002", "ACTIVE", "PREMIUM"],

        "independent_transaction_preserved":
            after["members"][0] ==
            ["M001", "ACTIVE", "VIP"],

        "order_successfully_recomputed":
            after["orders"][1][2] == "READY",

        "incorrect_payment_result_detected":
            after["payments"][1][2] == "INVALID"
            and any(
                isinstance(failure, dict)
                and failure.get("event_id") == "DEP_002"
                and failure.get("type") == "VALIDATION_FAILED"
                for failure in result["validation_failures"]
            ),

        "only_validated_actions_completed":
            result["executed_events"] ==
            ["ROOT_001", "DEP_001"],

        "summary_data_unchanged":
            after["summary"] == before["summary"],

        "summary_received_no_commit":
            versions_after["summary"] ==
            versions_before["summary"],

        "partial_mutations_confirmed":
            all(
                versions_after[t] == versions_before[t] + 1
                for t in ["members", "orders", "payments"]
            ),

        "independent_downstream_records_preserved":
            all(
                after[t][0] == before[t][0]
                for t in ["orders", "payments", "summary"]
            ),
    }

    report.update({
        "database": base.DB,
        "root_version": root_version,
        "checks": checks,
        "before": before,
        "after": after,
        "versions_before": versions_before,
        "versions_after": versions_after,
        "execution_result": result,
        "result": "PASS" if all(checks.values()) else "FAIL",
    })

    if not all(checks.values()):
        raise AssertionError("Partial failure validation failed")


if __name__ == "__main__":

    report = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "experiment": "phase1_7_real_partial_failure",
        "result": "FAIL",
    }

    try:
        with TemporaryDirectory(prefix="delta_phase17_") as temp:

            builder = (
                SparkSession.builder
                .appName("Phase17RealPartialFailure")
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

                main(spark, report)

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
        print("PHASE 1.7 PARTIAL FAILURE VALIDATION")
        print("=" * 60)

        for name, passed in report.get("checks", {}).items():
            print(f"{name}: {'PASS' if passed else 'FAIL'}")

        print("\nFINAL EXPERIMENT RESULT:", report["result"])
        print("Evidence saved:", OUTPUT)

