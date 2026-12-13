from pyspark.sql.functions import *
from skypoints.readers import read_country, read_master
from skypoints.transform import clean, country_to_canonical, master_to_canonical
import pytest

TS = "2024-01-31 00:00:00"

def _rows(df, *cols):
    return [tuple(r) for r in df.select(*cols).collect()]

def test_master_header_line_is_dropped_and_detail_lines_split(spark, sample_dir):
    df = master_to_canonical(read_master(spark, str(sample_dir / "members_20240115.txt"), TS))
    assert df.count() == 5
    assert ("Elena", "223457", "GLD", "USA") in _rows(df, "member_name", "member_id", "tier_code", "country")


def test_short_line_is_kept_and_marked_malformed(spark, sample_dir):
    df = master_to_canonical(read_master(spark, str(sample_dir / "members_20240116.txt"), TS))
    assert df.count() == 6
    bad = df.filter("malformed").collect()
    assert len(bad) == 1 and bad[0]["member_id"] is None


def test_empty_member_name_becomes_null(spark, sample_dir):
    df = master_to_canonical(read_master(spark, str(sample_dir / "members_20240116.txt"), TS))
    row = df.filter("member_id = '223460'").collect()[0]
    assert row["member_name"] is None


def test_country_file_columns_are_renamed(spark, sample_dir):
    df = country_to_canonical(read_country(spark, str(sample_dir / "IND.csv"), TS), "IND")
    assert ("Rahul", "C") in _rows(df, "member_name", "member_type")
    assert df.filter(col("country") != "IND").count() == 0


def test_aus_file_keeps_the_invalid_date_text(spark, sample_dir):
    df = country_to_canonical(read_country(spark, str(sample_dir / "AUS.csv"), TS), "AUS")
    assert df.filter("member_name = 'Jonnathan'").collect()[0]["enrollment_date"] == "2021-13-13"


def test_wrong_file_layout_is_rejected(spark, sample_dir):
    usa_as_aus = read_country(spark, str(sample_dir / "USA.csv"), TS)
    with pytest.raises(ValueError):
        country_to_canonical(usa_as_aus, "AUS")


def test_clean_turns_null_tokens_and_excel_times_into_values(spark):
    df = spark.createDataFrame([("NULL",), ("  ",), ("1997-12-13 00:00:00",), (" Mike ",)], ["x"])
    out = [r[0] for r in df.select(clean(col("x"))).collect()]
    assert out == [None, None, "1997-12-13", "Mike"]
