"""Run the full medallion pipeline locally: generate -> bronze -> silver -> gold, logging DQ results.

    uv run python -m lakehouse.pipeline            # generate 12 months of data and run everything
    uv run python -m lakehouse.pipeline --no-generate
"""

from __future__ import annotations

import argparse
import time
import uuid

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from . import bronze, gold, silver
from . import quality as dq
from .generate import generate
from .paths import LakehousePaths, default_paths
from .spark import get_spark


def run_all(paths: LakehousePaths, run_id: str | None = None) -> dict:
    spark = get_spark()
    run_id = run_id or time.strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6]
    results: list[dq.CheckResult] = []
    try:
        landed = bronze.run(spark, paths, run_id)
        results += silver.run(spark, paths, run_id)
        results += gold.run(spark, paths, run_id)
    finally:
        if results:
            dq.results_df(spark, results).write.format("delta").mode("append") \
                .save(paths.table("silver", "dq_results"))
    return {"run_id": run_id, "bronze_rows": landed, "checks": results}


def _summary(paths: LakehousePaths, out: dict) -> None:
    spark = get_spark()
    print(f"\nrun_id: {out['run_id']}")
    print(f"bronze rows landed: {out['bronze_rows']}")
    print("\nData-quality checks (QUAR = failing rows quarantined, run continues):")
    for r in out["checks"]:
        table_level = r.check.startswith(("unique:", "min_rows:", "fk:"))
        flag = "PASS" if r.passed else ("WARN" if r.severity == dq.WARN
                                        else "FAIL" if table_level else "QUAR")
        print(f"  {flag:4}  {r.table:28} {r.check:45} {r.failed_rows:>6} / {r.total_rows}")
    for t in ["fact_service_delivery", "dim_member_association", "dim_service", "dim_date",
              "agg_programme_month"]:
        n = spark.read.format("delta").load(paths.table("gold", t)).count()
        print(f"  gold_{t}: {n} rows")
    q = paths.table("silver", "quarantine")
    if not DeltaTable.isDeltaTable(spark, q):
        return
    qdf = spark.read.format("delta").load(q).where(F.col("dq_run_id") == out["run_id"])
    print(f"\nQuarantined rows this run: {qdf.count()}")
    qdf.select(F.explode("dq_failed_checks").alias("check")).groupBy("check").count() \
        .orderBy(F.desc("count")).show(truncate=False)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-generate", action="store_true")
    ap.add_argument("--months", type=int, default=12)
    args = ap.parse_args()
    paths = default_paths()
    if not args.no_generate:
        n = generate(paths.fs_landing, months=args.months)
        print(f"generated {n} source rows into {paths.fs_landing}")
    _summary(paths, run_all(paths))


if __name__ == "__main__":
    main()
