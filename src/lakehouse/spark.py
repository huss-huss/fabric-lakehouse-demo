"""Spark session helper.

In Microsoft Fabric a `spark` session already exists in every notebook, so `get_spark()` just returns it.
Locally it builds a Delta-enabled session that mirrors Fabric Runtime 1.3 (Spark 3.5, Delta 3.2).
"""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str = "fabric-lakehouse-demo") -> SparkSession:
    active = SparkSession.getActiveSession()
    if active is not None:  # Fabric notebook, or a session created earlier
        return active

    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
