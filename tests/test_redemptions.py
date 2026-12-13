from pyspark.sql.functions import *
import datetime as dt
from skypoints import redemptions as rx

def _bronze(spark, sample_dir):
    df = (spark.read.schema(rx.REDEMPTION_SCHEMA).json(str(sample_dir / "redemptions_20240115.json")))
    return df.select("*", col("_metadata.file_name").alias("source_file"),
                     monotonically_increasing_id().alias("row_id"),
                     lit("2024-01-31 00:00:00").cast("timestamp").alias("ingested_at"))

def test_flatten_gives_one_row_per_transaction(spark, sample_dir):
    flat = rx.flatten(_bronze(spark, sample_dir))
    assert flat.count() == 5
    row = flat.filter("txn_id = 'RX10091'").collect()[0]
    assert (row["member_id"], row["miles_raw"], row["partner"]) == ("223457", "12000", "AeroLink")

def test_member_with_empty_redemption_list_gives_no_rows(spark):
    df = spark.createDataFrame([("1", "20240115", [])], rx.REDEMPTION_SCHEMA)
    df = df.selectExpr("*", "'f.json' as source_file", "1L as row_id", "current_timestamp() as ingested_at")
    assert rx.flatten(df).count() == 0

def test_latest_status_wins_for_a_repeated_txn(spark, sample_dir):
    staged = rx.add_dq(rx.flatten(_bronze(spark, sample_dir)))
    latest = rx.latest_per_txn(staged)
    assert latest.filter("txn_id = 'RX10092'").collect()[0]["status"] == "COMPLETED"
    assert latest.count() == latest.select("txn_id").distinct().count()

def test_validation_flags_orphans_bad_miles_and_repeats(spark, sample_dir):
    keys = spark.createDataFrame([("223457",), ("223458",)], "member_key string")
    staged = rx.add_dq(rx.flatten(_bronze(spark, sample_dir)), keys)
    by_txn = {r["txn_id"]: (r["dq_errors"], r["dq_warnings"]) for r in staged.collect()
              if r["txn_id"] != "RX10092"}
    assert by_txn["RX10094"] == ("INVALID_MILES", "ORPHAN_MEMBER")
    assert by_txn["RX10091"] == ("", "")
    repeats = staged.filter("dq_warnings like '%DUPLICATE_TXN_IN_BATCH%'").collect()
    assert [r["txn_id"] for r in repeats] == ["RX10092"]

def test_join_back_to_member_profile(spark, sample_dir):
    staged = rx.add_dq(rx.flatten(_bronze(spark, sample_dir)))
    members = spark.createDataFrame([("223457", "Elena", "GLD", "USA")],
                                    "member_key string, member_name string, tier_code string, country_code string")
    joined = rx.attach_member(rx.latest_per_txn(staged), members)
    assert joined.count() == rx.latest_per_txn(staged).count()           # left join keeps every txn
    elena = joined.filter("member_id = '223457'").select("member_name").distinct().collect()
    assert [r[0] for r in elena] == ["Elena"]
    assert joined.filter("member_id = '223458'").collect()[0]["member_name"] is None
