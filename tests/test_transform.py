import datetime as dt
from pyspark.sql.functions import *
from skypoints.transform import (add_derived, add_keys_and_country, latest_per_member,
                                 parse_dates, plan_changes)

D = dt.date


def _dates(spark, system, col, values):
    """Run the real date parsing for one source / one column."""
    schema = "source_system string, enrollment_date string, last_flight_date string, dob string"
    rows = [(system, v if col == "enrollment_date" else None, v if col == "last_flight_date" else None,
             v if col == "dob" else None) for v in values]
    out = parse_dates(spark.createDataFrame(rows, schema))
    name = {"enrollment_date": "enrollment_dt", "last_flight_date": "last_flight_dt", "dob": "dob_dt"}[col]
    return [r[0] for r in out.select(name).collect()]

def test_usa_dates_with_lost_leading_zero(spark):
    got = _dates(spark, "USA", "enrollment_date", ["6152022", "1052022", "12282021"])
    assert got == [D(2022, 6, 15), D(2022, 1, 5), D(2021, 12, 28)]

def test_invalid_month_becomes_null(spark):
    assert _dates(spark, "AUS", "enrollment_date", ["2021-13-13", "2022-05-11"]) == [None, D(2022, 5, 11)]

def test_ind_dates_are_month_first(spark):
    assert _dates(spark, "IND", "dob", ["8/13/1982", "12/1/1998"]) == [D(1982, 8, 13), D(1998, 12, 1)]

def test_master_dates_use_their_own_layouts(spark):
    assert _dates(spark, "MASTER", "enrollment_date", ["20101012", "20231301"]) == [D(2010, 10, 12), None]
    assert _dates(spark, "MASTER", "dob", ["03051985", "3051985"]) == [D(1985, 5, 3), D(1985, 5, 3)]

def _derive(spark, dob, flight, as_of):
    df = spark.createDataFrame([(dob, flight)], "dob_dt date, last_flight_dt date")
    return add_derived(df, as_of).collect()[0]

def test_age_changes_on_the_birthday(spark):
    assert _derive(spark, D(1990, 6, 15), D(2024, 1, 1), "2024-06-14")["age"] == 33
    assert _derive(spark, D(1990, 6, 15), D(2024, 1, 1), "2024-06-15")["age"] == 34

def test_stale_member_is_only_after_90_days(spark):
    exactly_90 = _derive(spark, D(1990, 1, 1), D(2024, 1, 2), "2024-04-01")
    ninety_one = _derive(spark, D(1990, 1, 1), D(2024, 1, 1), "2024-04-01")
    assert exactly_90["days_since_flight"] == 90 and exactly_90["stale_member"] is False
    assert ninety_one["days_since_flight"] == 91 and ninety_one["stale_member"] is True

def test_missing_dates_give_null_age_and_null_stale_flag(spark):
    row = _derive(spark, None, None, "2024-01-01")
    assert row["age"] is None and row["stale_member"] is None

def test_country_aliases_map_to_one_code(spark):
    df = spark.createDataFrame([("MASTER", "1", "AU"), ("MASTER", "2", "aus"), ("MASTER", "3", "PHIL"),
                                ("MASTER", "4", "FRA")], "source_system string, member_id string, country string")
    got = [r["country_code"] for r in add_keys_and_country(df).orderBy("member_id").collect()]
    assert got == ["AUS", "AUS", "PHL", None]

def test_country_file_ids_get_a_prefix_so_they_do_not_collide(spark):
    df = spark.createDataFrame([("USA", "1", "USA"), ("IND", "1", "IND"), ("MASTER", "1", "CAN")],
                               "source_system string, member_id string, country string")
    keys = sorted(r["member_key"] for r in add_keys_and_country(df).collect())
    assert keys == ["1", "IND:1", "USA:1"]

# ------------------------------------------------------------ latest record wins
SCHEMA = ("member_key string, country_code string, file_date date, source_file string, "
          "row_id long, member_name string")

def test_newest_file_wins_and_later_line_wins_inside_a_file(spark):
    df = spark.createDataFrame([
        ("1", "IND", D(2024, 1, 15), "a.txt", 1, "old"),
        ("1", "CAN", D(2024, 1, 16), "b.txt", 1, "newer file"),
        ("2", "IND", D(2024, 1, 15), "a.txt", 1, "first line"),
        ("2", "IND", D(2024, 1, 15), "a.txt", 2, "second line"),
    ], SCHEMA)
    got = {r["member_key"]: r["member_name"] for r in latest_per_member(df).collect()}
    assert got == {"1": "newer file", "2": "second line"}

def _registry(spark, rows):
    return spark.createDataFrame(rows, "member_key string, country_code string, file_date date, "
                                       "source_file string, row_id long")

def test_plan_marks_a_member_who_moved_country(spark):
    registry = _registry(spark, [("223458", "IND", D(2024, 1, 15), "m_20240115.txt", 2)])
    batch = spark.createDataFrame([("223458", "CAN", D(2024, 1, 16), "m_20240116.txt", 1, "Ravi")], SCHEMA)
    row = plan_changes(batch, registry).collect()[0]
    assert (row["country_code"], row["prior_country_code"]) == ("CAN", "IND")

def test_plan_ignores_a_record_older_than_what_is_loaded(spark):
    registry = _registry(spark, [("1", "CAN", D(2024, 1, 16), "m_20240116.txt", 1)])
    late = spark.createDataFrame([("1", "IND", D(2024, 1, 15), "m_20240115.txt", 1, "late")], SCHEMA)
    assert plan_changes(late, registry).count() == 0

def test_plan_is_repeatable_after_the_registry_catches_up(spark):
    batch = spark.createDataFrame([("1", "IND", D(2024, 1, 15), "a.txt", 1, "x")], SCHEMA)
    first = plan_changes(batch, _registry(spark, []))
    assert first.count() == 1 and first.collect()[0]["prior_country_code"] is None
    registry = _registry(spark, [("1", "IND", D(2024, 1, 15), "a.txt", 1)])
    assert plan_changes(batch, registry).count() == 0          # same row again: nothing to do

def test_new_member_has_no_prior_country(spark):
    batch = spark.createDataFrame([("9", "USA", D(2024, 1, 15), "a.txt", 1, "x")], SCHEMA)
    row = plan_changes(batch, _registry(spark, [])).collect()[0]
    assert row["prior_country_code"] is None
