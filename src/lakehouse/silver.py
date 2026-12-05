"""Silver: typed, validated, de-duplicated data.

- Casts raw strings to proper types.
- Runs row-level data-quality checks; error rows go to `silver_quarantine` with the reasons attached.
- Removes exact duplicate submissions and keeps only the latest correction per business key.
- MERGEs into `silver_service_delivery` (upsert on the business key; only newer submissions win).
- Blocking table checks (unique key, min rows) stop the run before gold if they fail.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import quality as dq
from .generate import AGE_GROUPS, CHANNELS
from .paths import LakehousePaths

BUSINESS_KEY = ["report_month", "clinic_code", "service_code", "age_group", "channel"]
LINEAGE = ["_source_file", "_ingested_at", "_run_id"]


def _bronze(spark: SparkSession, paths: LakehousePaths, name: str) -> DataFrame:
    return spark.read.format("delta").load(paths.table("bronze", name))


def _write_quarantine(spark: SparkSession, paths: LakehousePaths, df: DataFrame) -> None:
    out = df.select(F.to_json(F.struct(*[c for c in df.columns if not c.startswith("dq_")]))
                    .alias("record"), "dq_failed_checks", "dq_table", "dq_run_id")
    out.write.format("delta").mode("append").save(paths.table("silver", "quarantine"))


def build_reference(spark: SparkSession, paths: LakehousePaths, run_id: str
                    ) -> tuple[DataFrame, DataFrame, list[dq.CheckResult]]:
    ma = _bronze(spark, paths, "member_associations").select(
        F.trim("ma_code").alias("ma_code"), F.trim("ma_name").alias("ma_name"),
        F.trim("country").alias("country"), F.upper(F.trim("iso3")).alias("iso3"),
        F.trim("region").alias("region"))
    svc_raw = _bronze(spark, paths, "services")
    svc = svc_raw.select(
        F.trim("service_code").alias("service_code"), F.trim("service_name").alias("service_name"),
        F.trim("category").alias("category"), F.col("cyp_factor").cast("double").alias("cyp_factor"))

    results = [
        dq.check_unique(ma, ["ma_code"], "silver_member_associations", run_id),
        dq.check_unique(svc, ["service_code"], "silver_services", run_id),
        dq.check_min_rows(ma, 1, "silver_member_associations", run_id),
        dq.check_min_rows(svc, 1, "silver_services", run_id),
    ]
    dq.raise_on_errors(results)
    ma.write.format("delta").mode("overwrite").save(paths.table("silver", "member_associations"))
    svc.write.format("delta").mode("overwrite").save(paths.table("silver", "services"))
    return ma, svc, results


def typed_service_delivery(raw: DataFrame) -> DataFrame:
    return raw.select(
        F.col("report_month").alias("report_month_raw"),
        F.to_date("report_month").alias("report_month"),
        F.trim("ma_code").alias("ma_code"),
        F.nullif(F.trim("clinic_code"), F.lit("")).alias("clinic_code"),
        F.trim("service_code").alias("service_code"),
        F.trim("age_group").alias("age_group"),
        F.trim("channel").alias("channel"),
        F.col("clients_served").alias("clients_served_raw"),
        F.col("clients_served").cast("int").alias("clients_served"),
        F.to_timestamp("submitted_at").alias("submitted_at"),
        *LINEAGE,
    )


def service_delivery_checks(ma: DataFrame, svc: DataFrame) -> list[dq.RowCheck]:
    return [
        dq.not_null("report_month"),
        dq.parses_as("report_month_raw", "report_month"),
        dq.not_null("clinic_code"),
        dq.not_null("submitted_at"),
        dq.parses_as("clients_served_raw", "clients_served"),
        dq.in_range("clients_served", low=0, high=100_000),
        dq.accepted_values("age_group", AGE_GROUPS),
        dq.accepted_values("channel", CHANNELS),
        dq.references("ma_code", ma, "ma_code"),
        dq.references("service_code", svc, "service_code"),
        # warning only: clinic code should start with its programme code
        dq.RowCheck("clinic_belongs_to_ma",
                    F.col("clinic_code").isNotNull() & ~F.col("clinic_code").startswith(F.col("ma_code")),
                    dq.WARN),
    ]


def latest_per_key(df: DataFrame) -> DataFrame:
    """Drop exact duplicates, then keep the most recent submission per business key."""
    w = Window.partitionBy(*BUSINESS_KEY).orderBy(F.col("submitted_at").desc(),
                                                 F.col("_ingested_at").desc())
    return (df.dropDuplicates(BUSINESS_KEY + ["clients_served", "submitted_at"])
            .withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn"))


def build_service_delivery(spark: SparkSession, paths: LakehousePaths, ma: DataFrame,
                           svc: DataFrame, run_id: str) -> list[dq.CheckResult]:
    raw = _bronze(spark, paths, "service_delivery").where(F.col("_run_id") == run_id)
    typed = typed_service_delivery(raw)
    valid, quarantine, results = dq.apply_row_checks(
        typed, service_delivery_checks(ma, svc), "silver_service_delivery", run_id)
    if quarantine.limit(1).count():
        _write_quarantine(spark, paths, quarantine)

    clean = latest_per_key(valid).select(
        *BUSINESS_KEY, "ma_code", "clients_served", "submitted_at", *LINEAGE)

    target = paths.table("silver", "service_delivery")
    if DeltaTable.isDeltaTable(spark, target):
        cond = " AND ".join(f"t.{k} = s.{k}" for k in BUSINESS_KEY)
        (DeltaTable.forPath(spark, target).alias("t").merge(clean.alias("s"), cond)
         .whenMatchedUpdateAll(condition="s.submitted_at > t.submitted_at")
         .whenNotMatchedInsertAll().execute())
    else:
        clean.write.format("delta").partitionBy("report_month").save(target)

    final = spark.read.format("delta").load(target)
    table_results = [
        dq.check_unique(final, BUSINESS_KEY, "silver_service_delivery", run_id),
        dq.check_min_rows(final, 1, "silver_service_delivery", run_id),
    ]
    dq.raise_on_errors(table_results)
    return results + table_results


def run(spark: SparkSession, paths: LakehousePaths, run_id: str) -> list[dq.CheckResult]:
    ma, svc, ref_results = build_reference(spark, paths, run_id)
    return ref_results + build_service_delivery(spark, paths, ma, svc, run_id)
