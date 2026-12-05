"""Gold: star schema for the Power BI semantic model (Direct Lake in Fabric).

  dim_member_association   one row per country programme (region drives row-level security)
  dim_service              service catalogue with category and CYP factor
  dim_date                 monthly calendar
  fact_service_delivery    clients served per month / clinic / service / age group / channel, with CYP
  agg_programme_month      pre-aggregated KPIs per programme and month
  security_user_access     user -> region / programme mapping used by dynamic RLS
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import quality as dq
from .paths import LakehousePaths

YOUTH_GROUPS = ["10-14", "15-19", "20-24"]

# Demo users for row-level security. In Fabric these are Entra ID UPNs; '*' grants all regions.
USER_ACCESS = [
    ("africa.lead@contoso.org", "Africa", "*"),
    ("southasia.lead@contoso.org", "South Asia", "*"),
    ("ethiopia.officer@contoso.org", "Africa", "MA-ETH"),
    ("global.analyst@contoso.org", "*", "*"),
]


def _silver(spark: SparkSession, paths: LakehousePaths, name: str) -> DataFrame:
    return spark.read.format("delta").load(paths.table("silver", name))


def _save(df: DataFrame, paths: LakehousePaths, name: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
        .save(paths.table("gold", name))


def build_fact(sd: DataFrame, svc: DataFrame) -> DataFrame:
    return (
        sd.join(svc.select("service_code", "cyp_factor"), "service_code", "left")
        .select(
            F.date_format("report_month", "yyyyMMdd").cast("int").alias("date_key"),
            "report_month", "ma_code", "clinic_code", "service_code", "age_group", "channel",
            "clients_served",
            F.round(F.col("clients_served") * F.coalesce("cyp_factor", F.lit(0.0)), 2).alias("cyp"),
            F.col("age_group").isin(YOUTH_GROUPS).alias("is_youth"),
        )
    )


def build_dim_date(fact: DataFrame) -> DataFrame:
    bounds = fact.agg(F.min("report_month").alias("lo"), F.max("report_month").alias("hi"))
    months = bounds.select(F.explode(F.sequence("lo", "hi", F.expr("interval 1 month")))
                           .alias("month_start"))
    return months.select(
        F.date_format("month_start", "yyyyMMdd").cast("int").alias("date_key"),
        "month_start",
        F.year("month_start").alias("year"),
        F.quarter("month_start").alias("quarter"),
        F.month("month_start").alias("month"),
        F.date_format("month_start", "MMM yyyy").alias("month_label"),
    )


def build_programme_month(fact: DataFrame) -> DataFrame:
    return fact.groupBy("report_month", "ma_code").agg(
        F.sum("clients_served").alias("clients_served"),
        F.round(F.sum("cyp"), 2).alias("cyp"),
        F.sum(F.when(F.col("is_youth"), F.col("clients_served")).otherwise(0)).alias("youth_clients"),
        F.countDistinct("clinic_code").alias("reporting_clinics"),
    ).withColumn("youth_share", F.round(F.col("youth_clients") / F.col("clients_served"), 4))


def run(spark: SparkSession, paths: LakehousePaths, run_id: str) -> list[dq.CheckResult]:
    ma = _silver(spark, paths, "member_associations")
    svc = _silver(spark, paths, "services")
    fact = build_fact(_silver(spark, paths, "service_delivery"), svc)
    dim_date = build_dim_date(fact)
    agg = build_programme_month(fact)
    access = spark.createDataFrame(USER_ACCESS, "user_upn string, region string, ma_code string")

    # Orphan check: every fact row must join to its dimensions (would break Power BI totals).
    orphans = fact.join(ma, "ma_code", "left_anti").count() + \
        fact.join(svc, "service_code", "left_anti").count()
    results = [
        dq.CheckResult("gold_fact_service_delivery", "fk:dimensions", dq.ERROR, orphans,
                       fact.count(), orphans == 0, run_id),
        dq.check_unique(dim_date, ["date_key"], "gold_dim_date", run_id),
    ]
    if orphans:
        raise dq.DataQualityError(f"{orphans} fact rows without a matching dimension row")

    _save(ma, paths, "dim_member_association")
    _save(svc, paths, "dim_service")
    _save(dim_date, paths, "dim_date")
    _save(fact, paths, "fact_service_delivery")
    _save(agg, paths, "agg_programme_month")
    _save(access, paths, "security_user_access")
    return results
