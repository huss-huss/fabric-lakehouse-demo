from lakehouse.generate import MEMBER_ASSOCIATIONS
from lakehouse.gold import USER_ACCESS
from lakehouse.rls import visible_programmes


def _frames(spark):
    ma = spark.createDataFrame(MEMBER_ASSOCIATIONS, "ma_code string, ma_name string, country string, "
                                                    "iso3 string, region string")
    access = spark.createDataFrame(USER_ACCESS, "user_upn string, region string, ma_code string")
    return ma, access


def codes(df):
    return sorted(r.ma_code for r in df.collect())


def test_regional_lead_sees_only_their_region(spark):
    ma, access = _frames(spark)
    assert codes(visible_programmes(ma, access, "africa.lead@contoso.org")) == [
        "MA-ETH", "MA-KEN", "MA-NGA", "MA-UGA"]


def test_country_officer_sees_one_programme(spark):
    ma, access = _frames(spark)
    assert codes(visible_programmes(ma, access, "ethiopia.officer@contoso.org")) == ["MA-ETH"]


def test_global_analyst_sees_all(spark):
    ma, access = _frames(spark)
    assert visible_programmes(ma, access, "global.analyst@contoso.org").count() == len(MEMBER_ASSOCIATIONS)


def test_unknown_user_sees_nothing(spark):
    ma, access = _frames(spark)
    assert visible_programmes(ma, access, "someone.else@contoso.org").count() == 0
