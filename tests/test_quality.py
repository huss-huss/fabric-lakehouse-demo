import pytest

from lakehouse import quality as dq


def test_row_checks_split_valid_and_quarantine(spark):
    df = spark.createDataFrame(
        [("a", 5), ("b", -1), (None, 3), ("x", 2)], "code string, n int")
    checks = [
        dq.not_null("code"),
        dq.in_range("n", low=0),
        dq.accepted_values("code", ["a", "b"], severity=dq.WARN),
    ]
    valid, quarantine, results = dq.apply_row_checks(df, checks, "t", "run1")

    assert sorted(r.code or "" for r in valid.collect()) == ["a", "x"]  # warn rows stay valid
    assert quarantine.count() == 2
    by_name = {r.check: r for r in results}
    assert by_name["not_null:code"].failed_rows == 1
    assert by_name["in_range:n"].failed_rows == 1
    assert by_name["accepted_values:code"].failed_rows == 1
    assert not by_name["accepted_values:code"].passed


def test_quarantine_records_reasons(spark):
    df = spark.createDataFrame([(None, -5)], "code string, n int")
    _, q, _ = dq.apply_row_checks(df, [dq.not_null("code"), dq.in_range("n", low=0)], "t", "r")
    assert sorted(q.first()["dq_failed_checks"]) == ["in_range:n", "not_null:code"]


def test_references(spark):
    ref = spark.createDataFrame([("A",), ("B",)], "k string")
    df = spark.createDataFrame([("A",), ("C",)], "k string")
    _, q, _ = dq.apply_row_checks(df, [dq.references("k", ref, "k")], "t", "r")
    assert [r.k for r in q.collect()] == ["C"]


def test_unique_blocks_run(spark):
    df = spark.createDataFrame([(1,), (1,), (2,)], "id int")
    res = dq.check_unique(df, ["id"], "t", "r")
    assert res.failed_rows == 2 and not res.passed
    with pytest.raises(dq.DataQualityError):
        dq.raise_on_errors([res])
