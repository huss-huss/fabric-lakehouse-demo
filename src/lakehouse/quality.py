"""Small, dependency-free data-quality framework for PySpark.

Row checks are boolean expressions that are TRUE when a row FAILS. `apply_row_checks` tags every row with the
names of the checks it failed, splits error-severity failures into a quarantine DataFrame, and returns one
result record per check (pass/fail, failing row count) that the pipeline appends to a `dq_results` Delta table.

Table checks (uniqueness, minimum row count) run on the cleaned output and fail the run if an error-severity
check fails, so bad data never reaches gold.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

ERROR, WARN = "error", "warn"


@dataclass(frozen=True)
class RowCheck:
    name: str
    fails_when: Column
    severity: str = ERROR
    description: str = ""


@dataclass
class CheckResult:
    table: str
    check: str
    severity: str
    failed_rows: int
    total_rows: int
    passed: bool
    run_id: str
    checked_at: datetime = field(default_factory=lambda: datetime.now(UTC))


class DataQualityError(RuntimeError):
    pass


# ---------- check builders ----------

def not_null(col: str, severity: str = ERROR) -> RowCheck:
    c = F.col(col)
    return RowCheck(f"not_null:{col}", c.isNull() | (F.trim(c.cast("string")) == ""), severity)


def accepted_values(col: str, values: Iterable, severity: str = ERROR) -> RowCheck:
    vals = list(values)
    return RowCheck(f"accepted_values:{col}", F.col(col).isNotNull() & ~F.col(col).isin(vals), severity)


def in_range(col: str, low=None, high=None, severity: str = ERROR) -> RowCheck:
    c = F.col(col)
    cond = F.lit(False)
    if low is not None:
        cond = cond | (c < low)
    if high is not None:
        cond = cond | (c > high)
    return RowCheck(f"in_range:{col}", c.isNotNull() & cond, severity)


def parses_as(col: str, typed_col: str, severity: str = ERROR) -> RowCheck:
    """Raw value present but the typed cast produced NULL (e.g. 'abc' -> int)."""
    return RowCheck(
        f"type_cast:{col}",
        F.col(col).isNotNull() & (F.trim(F.col(col)) != "") & F.col(typed_col).isNull(),
        severity,
    )


def references(col: str, ref_df: DataFrame, ref_col: str, severity: str = ERROR) -> RowCheck:
    """Referential integrity against a small reference table (collected; reference data is tiny)."""
    keys = [r[0] for r in ref_df.select(ref_col).distinct().collect()]
    return RowCheck(f"references:{col}->{ref_col}", F.col(col).isNotNull() & ~F.col(col).isin(keys),
                    severity)


# ---------- runners ----------

def apply_row_checks(df: DataFrame, checks: list[RowCheck], table: str, run_id: str
                     ) -> tuple[DataFrame, DataFrame, list[CheckResult]]:
    failed_arr = F.filter(
        F.array(*[F.when(c.fails_when, F.lit(c.name)) for c in checks]), lambda x: x.isNotNull()
    )
    error_names = [c.name for c in checks if c.severity == ERROR]
    tagged = df.withColumn("dq_failed_checks", failed_arr).cache()

    agg = tagged.agg(
        F.count(F.lit(1)).alias("_total"),
        *[F.sum(F.array_contains("dq_failed_checks", c.name).cast("int")).alias(f"c{i}")
          for i, c in enumerate(checks)],
    ).first()
    total = int(agg["_total"])
    results = [
        CheckResult(table, c.name, c.severity, int(agg[f"c{i}"] or 0), total,
                    int(agg[f"c{i}"] or 0) == 0, run_id)
        for i, c in enumerate(checks)
    ]

    has_error = F.arrays_overlap("dq_failed_checks", F.array(*[F.lit(n) for n in error_names])) \
        if error_names else F.lit(False)
    quarantine = tagged.where(has_error).withColumn("dq_table", F.lit(table)) \
        .withColumn("dq_run_id", F.lit(run_id))
    valid = tagged.where(~has_error)
    return valid, quarantine, results


def check_unique(df: DataFrame, keys: list[str], table: str, run_id: str,
                 severity: str = ERROR) -> CheckResult:
    total = df.count()
    dupes = df.groupBy(*keys).count().where("count > 1").agg(F.sum("count")).first()[0] or 0
    return CheckResult(table, f"unique:{'+'.join(keys)}", severity, int(dupes), total, dupes == 0, run_id)


def check_min_rows(df: DataFrame, minimum: int, table: str, run_id: str,
                   severity: str = ERROR) -> CheckResult:
    n = df.count()
    return CheckResult(table, f"min_rows:{minimum}", severity, 0 if n >= minimum else 1, n,
                       n >= minimum, run_id)


def raise_on_errors(results: list[CheckResult]) -> None:
    bad = [r for r in results if r.severity == ERROR and not r.passed and r.check.startswith(
        ("unique:", "min_rows:"))]
    if bad:
        detail = "; ".join(f"{r.table}.{r.check} ({r.failed_rows} rows)" for r in bad)
        raise DataQualityError(f"Blocking data-quality checks failed: {detail}")


def results_df(spark, results: list[CheckResult]) -> DataFrame:
    rows = [(r.run_id, r.table, r.check, r.severity, r.failed_rows, r.total_rows, r.passed,
             r.checked_at) for r in results]
    return spark.createDataFrame(
        rows,
        "run_id string, table_name string, check_name string, severity string, failed_rows long, "
        "total_rows long, passed boolean, checked_at timestamp",
    )
