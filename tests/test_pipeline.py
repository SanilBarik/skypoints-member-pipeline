"""Whole staging logic on the sample files, then the same steps the gold stream does
(drop error rows, latest wins, split by country) with plain DataFrames."""
from skypoints.config import COUNTRY_TABLES
from skypoints.transform import latest_per_member

def test_silver_row_and_error_counts(silver):
    assert silver.count() == 20
    assert silver.filter("dq_errors <> ''").count() == 6      # 5 bad member rows + 1 malformed line

def test_age_and_stale_flag_are_filled(silver):
    elena = silver.filter("member_id = '223457'").collect()[0]
    assert elena["age"] == 38 and elena["stale_member"] is True
    ravi = silver.filter("member_id = '223458' and country_code = 'CAN'").collect()[0]
    assert ravi["days_since_flight"] == 21 and ravi["stale_member"] is False

def test_each_member_ends_up_in_exactly_one_country(silver):
    final = latest_per_member(silver.filter("dq_errors = ''"))
    assert final.count() == 13
    assert final.count() == final.select("member_key").distinct().count()
    per_country = {r["country_code"]: r["n"] for r in final.groupBy("country_code").count()
                   .withColumnRenamed("count", "n").collect()}
    assert per_country == {"AUS": 3, "USA": 4, "IND": 3, "PHL": 1, "CAN": 2}
    assert set(per_country) <= set(COUNTRY_TABLES)


def test_member_who_moved_is_only_in_canada(silver):
    final = latest_per_member(silver.filter("dq_errors = ''"))
    ravi = final.filter("member_id = '223458'").collect()
    assert [r["country_code"] for r in ravi] == ["CAN"]
