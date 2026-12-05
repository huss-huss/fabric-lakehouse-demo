"""Bronze: land raw files into Delta as-is (all strings) plus lineage columns.

Incremental: a file already present in bronze (by name) is skipped, so re-running the pipeline is safe.
"""

from __future__ import annotations

import os

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .paths import LakehousePaths


def _read_csv_as_strings(spark: SparkSession, path: str) -> DataFrame:
    return (
        spark.read.option("header", True).option("inferSchema", False).option("mode", "PERMISSIVE")
        .csv(path)
        .withColumn("_source_file", F.element_at(F.split(F.input_file_name(), "/"), -1))
    )


def _with_lineage(df: DataFrame, run_id: str) -> DataFrame:
    return df.withColumn("_ingested_at", F.current_timestamp()).withColumn("_run_id", F.lit(run_id))


def ingest_reference(spark: SparkSession, paths: LakehousePaths, name: str, run_id: str) -> int:
    df = _with_lineage(_read_csv_as_strings(spark, f"{paths.landing}/{name}.csv"), run_id)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
        .save(paths.table("bronze", name))
    return df.count()


def ingest_service_delivery(spark: SparkSession, paths: LakehousePaths, run_id: str) -> int:
    target = paths.table("bronze", "service_delivery")
    src_dir = f"{paths.landing}/service_delivery"  # Spark path
    fs_dir = f"{paths.fs_landing}/service_delivery"  # same folder, for listing files
    files = sorted(f for f in os.listdir(fs_dir) if f.endswith(".csv")) if os.path.isdir(fs_dir) \
        else []

    seen: set[str] = set()
    if DeltaTable.isDeltaTable(spark, target):
        seen = {r[0] for r in spark.read.format("delta").load(target)
                .select("_source_file").distinct().collect()}
    new = [f"{src_dir}/{f}" for f in files if f not in seen]
    if not new:
        return 0

    df = _with_lineage(_read_csv_as_strings(spark, new), run_id)
    df.write.format("delta").mode("append").save(target)
    return df.count()


def run(spark: SparkSession, paths: LakehousePaths, run_id: str) -> dict[str, int]:
    return {
        "member_associations": ingest_reference(spark, paths, "member_associations", run_id),
        "services": ingest_reference(spark, paths, "services", run_id),
        "service_delivery": ingest_service_delivery(spark, paths, run_id),
    }


def latest_run_id(spark: SparkSession, paths: LakehousePaths) -> str:
    """Run id of the most recent bronze load (for running silver/gold notebooks by hand)."""
    row = (spark.read.format("delta").load(paths.table("bronze", "service_delivery"))
           .orderBy(F.col("_ingested_at").desc()).select("_run_id").first())
    if row is None:
        raise RuntimeError("bronze_service_delivery is empty: run the bronze notebook first")
    return row[0]
