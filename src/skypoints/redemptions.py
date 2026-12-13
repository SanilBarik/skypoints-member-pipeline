"""Partner JSON redemption feed: flatten, validate, pick the latest per txn, join to members."""
from pyspark.sql import Window
from pyspark.sql.functions import *
from pyspark.sql.types import *
from .config import VALID_TXN_STATUS

# Every field is read as a string on purpose: a bad value must not be turned into null
# silently by the JSON reader, we want to see it and flag it.
REDEMPTION_SCHEMA = StructType([
    StructField("member_id", StringType()),
    StructField("feed_date", StringType()),
    StructField("redemptions", ArrayType(StructType([
        StructField("txn_id", StringType()),
        StructField("txn_date", StringType()),
        StructField("partner", StringType()),
        StructField("miles_redeemed", StringType()),
        StructField("status", StringType()),
    ]))),
])

STAGING_COLUMNS = ["txn_id", "member_id", "feed_date", "txn_date", "partner", "miles_redeemed",
                   "status", "source_file", "row_id", "ingested_at", "dq_errors", "dq_warnings"]
CORE_COLUMNS = ["txn_id", "member_id", "feed_date", "txn_date", "partner", "miles_redeemed",
                "status", "source_file", "ingested_at"]

def flatten(bronze):
    """One JSON record (a member + array of redemptions) -> one row per transaction.
    A member with an empty array produces no rows."""
    t = col("t")
    return (bronze
            .select(trim("member_id").alias("member_id"), col("feed_date").alias("feed_raw"),
                    "source_file", "row_id", "ingested_at", explode("redemptions").alias("t"))
            .select("member_id", "feed_raw", "source_file", "row_id", "ingested_at",
                    t["txn_id"].alias("txn_id"), t["txn_date"].alias("txn_raw"),
                    t["partner"].alias("partner"), t["miles_redeemed"].alias("miles_raw"),
                    t["status"].alias("status")))


def add_dq(flat, member_keys=None):
    """Typed columns + dq flags. member_keys is a DataFrame with a member_key column
    (the registry); without it the orphan check is skipped."""
    c = col
    df = (flat
          .withColumn("feed_date", try_to_timestamp(c("feed_raw"), lit("yyyyMMdd")).cast("date"))
          .withColumn("txn_date", try_to_timestamp(c("txn_raw"), lit("yyyyMMdd")).cast("date"))
          .withColumn("miles_redeemed", expr("try_cast(miles_raw as bigint)"))
          .withColumn("_dup", row_number().over(
              Window.partitionBy("txn_id").orderBy(c("feed_date").desc(), c("source_file").desc(),
                                                   c("row_id").desc())) > 1))
    if member_keys is not None:
        keys = member_keys.select(c("member_key").alias("_known")).distinct()
        df = df.join(keys, df["member_id"] == keys["_known"], "left")
        orphan = c("member_id").isNotNull() & c("_known").isNull()
    else:
        df = df.withColumn("_known", lit(None).cast("string"))
        orphan = lit(False)

    def codes(pairs):
        return concat_ws(",", *[when(cond, lit(code)) for cond, code in pairs])

    errors = [
        (c("txn_id").isNull() | (trim("txn_id") == ""), "MANDATORY_TXN_ID"),
        (c("member_id").isNull() | (c("member_id") == ""), "MANDATORY_MEMBER_ID"),
        (c("txn_date").isNull(), "INVALID_TXN_DATE"),
        (c("miles_redeemed").isNull() | (c("miles_redeemed") <= 0), "INVALID_MILES"),
    ]
    warnings = [
        (c("status").isNull() | ~c("status").isin(*VALID_TXN_STATUS), "UNKNOWN_STATUS"),
        (c("txn_date") > c("feed_date"), "TXN_AFTER_FEED_DATE"),
        (c("_dup") & c("txn_id").isNotNull(), "DUPLICATE_TXN_IN_BATCH"),
        (orphan, "ORPHAN_MEMBER"),
    ]
    return (df.withColumn("dq_errors", codes(errors)).withColumn("dq_warnings", codes(warnings))
              .select(*STAGING_COLUMNS))


def latest_per_txn(df):
    """A txn can come again with a new status (PENDING -> COMPLETED). Newest feed wins."""
    w = Window.partitionBy("txn_id").orderBy(col("feed_date").desc(), col("source_file").desc(),
                                             col("row_id").desc())
    return df.withColumn("_rn", row_number().over(w)).filter("_rn = 1").drop("_rn")


def attach_member(redemptions, members):
    """Join back to the member profile: redemption.member_id = member_key.
    Left join so a redemption without a profile is kept (it is an orphan, not a lost row)."""
    m = members.select(col("member_key").alias("_key"), "member_name", "tier_code", "country_code")
    return (redemptions.join(m, redemptions["member_id"] == m["_key"], "left").drop("_key"))
