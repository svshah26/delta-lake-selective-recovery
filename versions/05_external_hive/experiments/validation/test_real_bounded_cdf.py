import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from src.cdf.change_discovery import discover_update_changes
from src.scope.scope import DeltaTarget


OUTPUT = Path(
    "results/phase1_safety/real_bounded_cdf.json"
)


def create_target(spark, directory, name, rows, schema, keys):

    path = str(Path(directory) / name)

    (
        spark.createDataFrame(rows, schema=schema)
        .write.format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .mode("errorifexists")
        .save(path)
    )

    table = DeltaTable.forPath(spark, path)

    table.update(
        set={"amount": "amount + 10"}
    )

    version = int(
        table.history(1).select("version").first()[0]
    )

    target = DeltaTarget(
        path,
        "path",
        tuple(keys),
    )

    return target, version


def expect_abstain(fn, expected_message):

    try:
        fn()

    except ValueError as exc:

        if expected_message.lower() not in str(exc).lower():
            raise

        return str(exc)

    raise AssertionError(
        "Expected recovery discovery to abstain"
    )


def current_version(spark, target):

    return int(
        DeltaTable.forPath(spark, target.identifier)
        .history(1)
        .select("version")
        .first()[0]
    )


def main(spark, directory, report):

    checks = report["checks"]
    evidence = report["evidence"]

    targets = []

    # ==========================================
    # CASE 1: Bounded CDF collection
    # ==========================================

    target, version = create_target(
        spark,
        directory,
        "threshold_orders",
        [
            ("O001", 10),
            ("O002", 20),
            ("O003", 30),
        ],
        "order_id STRING, amount INT",
        ["order_id"],
    )

    targets.append((target, version))

    reason = expect_abstain(
        lambda: discover_update_changes(
            spark,
            target,
            version,
            ["order_id"],
            max_rows=2,
        ),
        "threshold",
    )

    checks["threshold_exceeded_abstains"] = True
    evidence["threshold_abstention_reason"] = reason

    # ==========================================
    # CASE 2: Exact safety threshold
    # ==========================================

    changes = discover_update_changes(
        spark,
        target,
        version,
        ["order_id"],
        max_rows=3,
    )

    actual = sorted(
        (change.key[0], change.before, change.after)
        for change in changes.changes
    )

    expected = [
        ("O001", 10, 20),
        ("O002", 20, 30),
        ("O003", 30, 40),
    ]

    checks["exact_threshold_allowed"] = (
        len(changes.changed_keys) == 3
    )

    checks["exact_cell_changes_discovered"] = (
        actual == expected
    )

    evidence["expected_cell_changes"] = expected
    evidence["actual_cell_changes"] = actual

    # ==========================================
    # CASE 3: Duplicate recovery keys
    # ==========================================

    duplicate, duplicate_version = create_target(
        spark,
        directory,
        "duplicate_orders",
        [
            ("O001", 10),
            ("O001", 20),
        ],
        "order_id STRING, amount INT",
        ["order_id"],
    )

    targets.append((duplicate, duplicate_version))

    reason = expect_abstain(
        lambda: discover_update_changes(
            spark,
            duplicate,
            duplicate_version,
            ["order_id"],
            max_rows=10,
        ),
        "duplicate",
    )

    checks["duplicate_keys_abstain"] = True
    evidence["duplicate_abstention_reason"] = reason

    # ==========================================
    # CASE 4: NULL recovery keys
    # ==========================================

    nullable, nullable_version = create_target(
        spark,
        directory,
        "null_orders",
        [
            (None, 10),
            ("O002", 20),
        ],
        "order_id STRING, amount INT",
        ["order_id"],
    )

    targets.append((nullable, nullable_version))

    reason = expect_abstain(
        lambda: discover_update_changes(
            spark,
            nullable,
            nullable_version,
            ["order_id"],
            max_rows=10,
        ),
        "null",
    )

    checks["null_keys_abstain"] = True
    evidence["null_abstention_reason"] = reason

    # ==========================================
    # CASE 5: Composite recovery keys
    # ==========================================

    composite, composite_version = create_target(
        spark,
        directory,
        "composite_orders",
        [
            ("O001", "L001", 10),
            ("O001", "L002", 20),
        ],
        "order_id STRING, line_id STRING, amount INT",
        ["order_id", "line_id"],
    )

    targets.append((composite, composite_version))

    result = discover_update_changes(
        spark,
        composite,
        composite_version,
        ["order_id", "line_id"],
        max_rows=2,
    )

    expected_keys = {
        ("O001", "L001"),
        ("O001", "L002"),
    }

    actual_composite = sorted(
        (change.key, change.before, change.after)
        for change in result.changes
    )

    checks["composite_keys_supported"] = (
        result.changed_keys == expected_keys
        and actual_composite == [
            (("O001", "L001"), 10, 20),
            (("O001", "L002"), 20, 30),
        ]
    )

    evidence["composite_cell_changes"] = actual_composite

    # ==========================================
    # CASE 6: Read-only discovery verification
    # ==========================================

    version_results = {}

    for table, before in targets:

        after = current_version(spark, table)

        version_results[
            Path(table.identifier).name
        ] = {
            "before": before,
            "after": after,
            "unchanged": before == after,
        }

    checks["discovery_did_not_mutate_tables"] = all(
        value["unchanged"]
        for value in version_results.values()
    )

    evidence["table_versions"] = version_results

    report["result"] = (
        "PASS" if all(checks.values()) else "FAIL"
    )

    if report["result"] != "PASS":
        raise AssertionError(
            "Real bounded CDF validation failed"
        )


if __name__ == "__main__":

    report = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "experiment": "phase2_1_real_bounded_cdf",
        "checks": {},
        "evidence": {},
        "result": "FAIL",
    }

    try:

        with TemporaryDirectory(
            prefix="delta_phase21_"
        ) as directory:

            builder = (
                SparkSession.builder
                .appName("Phase21RealBoundedCDF")
                .master("local[4]")
                .config(
                    "spark.sql.extensions",
                    "io.delta.sql.DeltaSparkSessionExtension",
                )
                .config(
                    "spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog",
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

                main(spark, directory, report)

            finally:
                spark.stop()

    except Exception as exc:
        report["error"] = str(exc)
        raise

    finally:

        OUTPUT.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        OUTPUT.write_text(
            json.dumps(report, indent=2, default=str)
        )

        print("\n" + "=" * 60)
        print("PHASE 2.1 REAL CDF VALIDATION")
        print("=" * 60)

        for name, passed in report["checks"].items():
            print(
                f"{name}: {'PASS' if passed else 'FAIL'}"
            )

        print("\nFINAL RESULT:", report["result"])
        print("Evidence saved:", OUTPUT)

