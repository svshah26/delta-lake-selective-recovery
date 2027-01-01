from typing import Optional
from pyspark.sql import SparkSession, DataFrame

def read_history(spark: SparkSession, full_table_name: str, limit: Optional[int] = None) -> DataFrame:
    df = spark.sql(f"DESCRIBE HISTORY {full_table_name}")
    return df.limit(limit) if limit else df

def read_cdf(spark: SparkSession, full_table_name: str, start_version: int, end_version: Optional[int] = None) -> DataFrame:
    reader = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start_version)
    if end_version is not None:
        reader = reader.option("endingVersion", end_version)
    return reader.table(full_table_name)
