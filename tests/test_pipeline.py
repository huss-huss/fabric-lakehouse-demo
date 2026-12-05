"""End-to-end: generate data, run bronze -> silver -> gold twice, check results and idempotency."""

import pytest
from pyspark.sql import functions as F

from lakehouse.generate import generate
from lakehouse.paths import LakehousePaths
from lakehouse.pipeline import run_all
from lakehouse.silver import BUSINESS_KEY


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    paths = LakehousePaths(str(tmp_path_factory.mktemp("lake")))
    generate(paths.landing, months=2)
    first = run_all(paths, run_id="run-1")
    return paths, first


def load(spark, paths, layer, name):
    return spark.read.format("delta").load(paths.table(layer, name))


def test_bad_rows_are_quarantined_not_in_gold(spark, lake):
    paths, _ = lake
    fact = load(spark, paths, "gold", "fact_service_delivery")
    assert fact.where("clients_served < 0").count() == 0
    assert fact.where("service_code = 'SRV-XXX'").count() == 0
    assert fact.where("clinic_code IS NULL").count() == 0
    assert load(spark, paths, "silver", "quarantine").count() > 0


def test_one_row_per_business_key_and_latest_correction_wins(spark, lake):
    paths, _ = lake
    sd = load(spark, paths, "silver", "service_delivery")
    assert sd.count() == sd.select(*BUSINESS_KEY).distinct().count()
    # corrections were submitted at 23:30; none of the superseded 18:00 versions may survive
    bronze = load(spark, paths, "bronze", "service_delivery")
    corrected = bronze.where(F.col("submitted_at").endswith("T23:30:00Z")) \
        .select("report_month", "clinic_code", "service_code", "age_group", "channel").distinct()
    joined = sd.withColumn("report_month", F.col("report_month").cast("string")) \
        .join(corrected, BUSINESS_KEY)
    assert joined.count() > 0
    assert joined.where(F.hour("submitted_at") != 23).count() == 0


def test_dq_results_logged(spark, lake):
    paths, first = lake
    res = load(spark, paths, "silver", "dq_results").where("run_id = 'run-1'")
    assert res.count() == len(first["checks"])
    assert res.where("check_name = 'unique:report_month+clinic_code+service_code+age_group+channel'"
                     ).first()["passed"]


def test_rerun_is_idempotent(spark, lake):
    paths, _ = lake
    before = load(spark, paths, "gold", "fact_service_delivery").count()
    second = run_all(paths, run_id="run-2")
    assert second["bronze_rows"]["service_delivery"] == 0  # files already ingested
    assert load(spark, paths, "gold", "fact_service_delivery").count() == before


def test_new_month_is_merged_incrementally(spark, lake):
    paths, _ = lake
    before = load(spark, paths, "silver", "service_delivery").count()
    generate(paths.landing, months=3)  # same seed: months 1-2 unchanged, month 3 is new
    out = run_all(paths, run_id="run-3")
    assert out["bronze_rows"]["service_delivery"] > 0
    after = load(spark, paths, "silver", "service_delivery")
    assert after.count() > before
    assert after.select("report_month").distinct().count() == 3
