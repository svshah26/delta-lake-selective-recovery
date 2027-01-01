from __future__ import annotations

def read_version(spark,target,version:int):
    if target.kind=="table":
        name=target.identifier.replace("'","''")
        return spark.sql(f"SELECT * FROM table_changes('{name}', {int(version)}, {int(version)})")
    return (spark.read.format("delta").option("readChangeFeed","true")
            .option("startingVersion",int(version)).option("endingVersion",int(version)).load(target.identifier))
