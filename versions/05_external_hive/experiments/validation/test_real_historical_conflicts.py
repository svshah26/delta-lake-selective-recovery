import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from delta.tables import DeltaTable

from src.spark_session import create_spark_session
from src.scope.scope import DeltaTarget
from src.cdf.change_discovery import discover_update_changes
from src.safety.conflict_checker import find_same_cell_conflicts


def main():
    with TemporaryDirectory(prefix="delta_phase1_safety_") as temp:
        path = str(Path(temp) / "orders")
        spark = create_spark_session("Phase1HistoricalConflictTest", master="local[4]")

        try:
            # Synthetic baseline records.
            records = [
                ("O001", 15, "Original"),
                ("O002", 15, "Original"),
                ("O003", 15, "Original"),
            ]

            columns = ["order_id", "shipping_fee", "notes"]

            (
                spark.createDataFrame(records, columns)
                .write.format("delta")
                .option("delta.enableChangeDataFeed", "true")
                .mode("errorifexists")
                .save(path)
            )

            dt = DeltaTable.forPath(spark, path)

            # Inject a controlled faulty update.
            dt.update(set={"shipping_fee": "75"})

            root_version = int(
                dt.history(1).select("version").first()[0]
            )

            # O001: Independent legitimate column update.
            dt.update(
                condition="order_id = 'O001'",
                set={"notes": "'Legitimate update'"},
            )

            # O002: Historical same-cell conflict.
            dt.update(
                condition="order_id = 'O002'",
                set={"shipping_fee": "50"},
            )

            dt.update(
                condition="order_id = 'O002'",
                set={"shipping_fee": "75"},
            )

            # O003: Delete and reinsert.
            dt.delete("order_id = 'O003'")

            (
                spark.createDataFrame(
                    [("O003", 75, "Reinserted")],
                    columns,
                )
                .write.format("delta")
                .mode("append")
                .save(path)
            )

            target = DeltaTarget(
                path,
                "path",
                ("order_id",),
            )

            changeset = discover_update_changes(
                spark,
                target,
                root_version,
                ["order_id"],
            )

            version_before = int(
                dt.history(1).select("version").first()[0]
            )

            conflicts = find_same_cell_conflicts(
                spark,
                changeset,
            )

            version_after = int(
                dt.history(1).select("version").first()[0]
            )

            actual = {
                str(change.key[0])
                for change in conflicts
            }

            expected = {"O002", "O003"}

            checks = {
                "root_records_discovered":
                    len(changeset.changed_keys) == 3,

                "independent_column_change_allowed":
                    "O001" not in actual,

                "historical_same_cell_conflict_detected":
                    "O002" in actual,

                "delete_reinsert_conflict_detected":
                    "O003" in actual,

                "exact_conflict_scope":
                    actual == expected,

                "validation_did_not_mutate_table":
                    version_before == version_after,
            }

            passed = all(checks.values())

            result = {
                "timestamp_utc":
                    datetime.now(timezone.utc).isoformat(),

                "experiment":
                    "real_delta_historical_conflicts",

                "spark_version": spark.version,
                "root_version": root_version,
                "latest_version": version_after,
                "expected_conflicts": sorted(expected),
                "actual_conflicts": sorted(actual),
                "checks": checks,
                "result": "PASS" if passed else "FAIL",
            }

            print(json.dumps(result, indent=2))

            output = Path(
                "results/phase1_safety/"
                "real_historical_conflicts.json"
            )

            output.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            output.write_text(
                json.dumps(result, indent=2)
            )

            print(f"\nEvidence saved: {output}")

            if not passed:
                raise AssertionError(
                    "Integration validation failed"
                )

        finally:
            spark.stop()


if __name__ == "__main__":
    main()
