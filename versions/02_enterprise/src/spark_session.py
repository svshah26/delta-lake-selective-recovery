from __future__ import annotations

import os

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def create_spark_session(
    app_name: str = "DeltaSelectiveRecovery",
    master: str = "local[*]",
) -> SparkSession:
    """
    Create the Spark session used by the Delta Selective Recovery Framework.

    Normal Spark runtime logging is reduced to ERROR so that routine WARN/INFO
    messages do not overwhelm operator-facing framework output.

    Genuine Spark ERROR/FATAL messages and Python exceptions remain visible.
    """

    # Avoid the recurring hostname/loopback warning on this research host.
    # Do not overwrite an explicitly supplied environment setting.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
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
            "hive",
        )
        # Keep normal Spark console output quiet.
        .config("spark.ui.showConsoleProgress", "false")
        # Avoid the large-plan truncation warning we observed.
        .config("spark.sql.debug.maxToStringFields", "200")
    )

    spark = (
        configure_spark_with_delta_pip(builder)
        .enableHiveSupport()
        .getOrCreate()
    )

    # ERROR suppresses routine WARN/INFO output while preserving real errors.
    spark.sparkContext.setLogLevel("ERROR")

    return spark
