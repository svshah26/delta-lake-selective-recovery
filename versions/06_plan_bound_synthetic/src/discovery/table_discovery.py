from typing import List, Dict
from pyspark.sql import SparkSession

def discover_tables(spark: SparkSession, database: str) -> List[Dict[str, object]]:
    rows = spark.sql(f"SHOW TABLES IN `{database}`").collect()
    return [{"database": database, "table_name": r.tableName, "is_temporary": r.isTemporary} for r in rows]

def describe_table(spark: SparkSession, database: str, table: str) -> Dict[str, object]:
    full = f"`{database}`.`{table}`"
    detail = spark.sql(f"DESCRIBE DETAIL {full}").first().asDict(recursive=True)
    return {"database": database, "table_name": table, "format": detail.get("format"),
            "location": detail.get("location"), "properties": detail.get("properties", {})}
