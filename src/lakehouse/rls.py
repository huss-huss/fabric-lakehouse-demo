"""Python mirror of the semantic model's dynamic RLS rule, so the rule itself is unit-tested.

DAX (fabric-stage2/ProgrammeKPIs.SemanticModel/definition/roles/Programme access (dynamic).tmdl):
  ("*" IN regions || [region] IN regions) && ("*" IN codes || [ma_code] IN codes)
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def visible_programmes(dim_ma: DataFrame, access: DataFrame, user_upn: str) -> DataFrame:
    mine = access.where(F.col("user_upn") == user_upn)
    regions = {r.region for r in mine.select("region").distinct().collect()}
    codes = {r.ma_code for r in mine.select("ma_code").distinct().collect()}
    region_ok = F.lit(True) if "*" in regions else F.col("region").isin(list(regions) or [""])
    code_ok = F.lit(True) if "*" in codes else F.col("ma_code").isin(list(codes) or [""])
    return dim_ma.where(region_ok & code_ok)
