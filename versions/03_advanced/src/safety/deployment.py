"""Explicit deployment capability declaration and observable commit fence.

A version fence detects drift; it is not a distributed lock. The operator must
ensure no other writers can modify the declared incident scope.
"""
from dataclasses import dataclass, asdict
from delta.tables import DeltaTable


@dataclass(frozen=True)
class DeploymentProfile:
    writer_isolation: str = "unknown"
    atomic_multi_table: str = "not_verified"

    def authorize(self):
        if self.writer_isolation not in {"isolated_synthetic", "externally_quiesced"}:
            raise ValueError("ABSTAIN: Exclusive writer isolation is not declared")
        # Never use an atomic path that is not implemented or tested here.
        if self.atomic_multi_table not in {"not_verified", "unavailable"}:
            raise ValueError("ABSTAIN: Atomic multi-table mode is not implemented")


def runtime_capabilities(spark, profile):
    return {
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "catalog_implementation": spark.conf.get("spark.sql.catalogImplementation"),
        "declared_profile": asdict(profile),
        "execution_mode": "sequential_validated_commits",
        "atomic_multi_table_execution": False,
        "writer_isolation_verified_by_framework": False,
    }


def snapshot_versions(spark, database, tables):
    result = {}
    for table in tables:
        if not table or not database:
            raise ValueError("ABSTAIN: Invalid declared scope")
        name = f"`{database.replace(chr(96), chr(96)*2)}`.`{table.replace(chr(96), chr(96)*2)}`"
        row = DeltaTable.forName(spark, name).history(1).select("version", "userMetadata").first()
        if row is None:
            raise ValueError(f"ABSTAIN: Missing table history for {table}")
        result[table] = (int(row["version"]), row["userMetadata"])
    return result


class VersionFence:
    def __init__(self, read, initial):
        self.read = read
        self.expected = dict(initial)

    def verify(self):
        observed = self.read()
        if observed != self.expected:
            raise ValueError("ABSTAIN: Declared table version or commit metadata drift")

    def before_action(self, action):
        self.verify()
        if action.table_name not in self.expected:
            raise ValueError("ABSTAIN: Action outside declared scope")

    def after_action(self, action, metadata):
        observed = self.read()
        expected = dict(self.expected)
        expected[action.table_name] = (
            expected[action.table_name][0] + 1, metadata
        )
        if observed != expected:
            raise ValueError("Recovery commit footprint or provenance mismatch")
        self.expected = observed
