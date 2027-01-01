"""Real Spark evidence for bounded current keys and version drift."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime, timezone
from uuid import uuid4

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from src.scope.scope import DeltaTarget
from src.safety.conflict_checker import current_rows
from src.safety.deployment import VersionFence, snapshot_versions

OUT = Path("results/phase1_safety/real_key_fence.json")
report = {"timestamp_utc": datetime.now(timezone.utc).isoformat(),
          "experiment": "real_key_fence", "checks": {}, "result": "FAIL"}

def expect_error(fn, expected):
    try:
        fn()
    except ValueError as exc:
        return expected.lower() in str(exc).lower()
    return False

try:
    with TemporaryDirectory(prefix="delta_key_fence_") as tmp:
        spark = configure_spark_with_delta_pip(
            SparkSession.builder.appName("KeyFenceValidation").master("local[4]")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.warehouse.dir", Path(tmp).as_uri())
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
        ).getOrCreate()
        try:
            spark.sparkContext.setLogLevel("WARN")
            db = "keyfence_" + uuid4().hex[:10]
            spark.sql(f"CREATE DATABASE {db}")
            name = f"{db}.orders"
            spark.sql(f"CREATE TABLE {name} USING DELTA AS SELECT * FROM VALUES (1,10),(2,20) t(id,amount)")
            target = DeltaTarget(name, "table", ("id",))
            initial = snapshot_versions(spark, db, ["orders"])
            report["checks"]["unique_current_keys"] = len(current_rows(spark, target, ["id"], {(1,), (2,)})) == 2
            report["checks"]["missing_key_not_present"] = current_rows(spark, target, ["id"], {(3,)}) == []
            report["checks"]["read_only"] = snapshot_versions(spark, db, ["orders"]) == initial
            fence = VersionFence(lambda: snapshot_versions(spark, db, ["orders"]), initial)
            spark.sql(f"INSERT INTO {name} VALUES (1,10)")
            report["checks"]["duplicate_current_key_rejected"] = expect_error(
                lambda: current_rows(spark, target, ["id"], {(1,)}), "duplicate")
            report["checks"]["external_version_drift_rejected"] = expect_error(fence.verify, "drift")
            report["spark_version"] = spark.version
            report["result"] = "PASS" if all(report["checks"].values()) else "FAIL"
            if report["result"] != "PASS":
                raise AssertionError(report["checks"])
        finally:
            spark.stop()
except Exception as exc:
    report["error"] = str(exc)
    raise
finally:
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
