"""Data quality rules for the member data.

add_dq() adds two string columns:
  dq_errors    comma separated rule names, the row must NOT go to the country tables
  dq_warnings  the row is loaded but reported
'' means nothing found.
"""
from pyspark.sql import Window
from pyspark.sql.functions import *

from .config import FIELD_LENGTHS, MAX_AGE, MIN_AGE, VALID_ACTIVE_FLAGS, VALID_TIERS

def _codes(pairs):
    # concat_ws skips nulls, so a rule that does not fire simply adds nothing
    return concat_ws(",", *[when(cond, lit(code)) for cond, code in pairs])

def add_dq(df, as_of):
    today = lit(str(as_of)).cast("date")
    c = col

    # checks that need to look at other rows of the same batch
    df = (df
          .withColumn("_dup", row_number().over(
              Window.partitionBy("member_key", "source_file").orderBy(c("row_id").desc())) > 1)
          .withColumn("_reused", (c("member_id").isNotNull()) & (size(collect_set("member_name").over(
              Window.partitionBy("member_id"))) > 1)))

    errors = [
        (c("member_id").isNull(), "MANDATORY_MEMBER_ID"),
        (c("member_name").isNull(), "MANDATORY_MEMBER_NAME"),
        (c("enrollment_date").isNull(), "MANDATORY_ENROLLMENT_DATE"),
        (c("enrollment_date").isNotNull() & c("enrollment_dt").isNull(), "INVALID_ENROLLMENT_DATE"),
        (c("country_code").isNull(), "UNKNOWN_COUNTRY"),
        (c("tier_code").isNotNull() & ~c("tier_code").isin(*VALID_TIERS), "INVALID_TIER"),
        ((c("enrollment_dt") > today) | (c("last_flight_dt") > today), "FUTURE_DATE"),
        ((c("age") < MIN_AGE) | (c("age") > MAX_AGE), "AGE_OUT_OF_RANGE"),
    ] + [(length(c(col)) > n, f"TOO_LONG_{col.upper()}") for col, n in FIELD_LENGTHS.items()]

    warnings = [
        (c("dob").isNull(), "MISSING_DOB"),
        (c("dob").isNotNull() & c("dob_dt").isNull(), "INVALID_DOB"),
        (c("last_flight_date").isNotNull() & c("last_flight_dt").isNull(), "INVALID_LAST_FLIGHT_DATE"),
        (c("tier_code").isNull(), "MISSING_TIER"),
        (c("is_active").isNotNull() & ~c("is_active").isin(*VALID_ACTIVE_FLAGS), "INVALID_ACTIVE_FLAG"),
        (c("last_flight_dt") < c("enrollment_dt"), "FLIGHT_BEFORE_ENROLLMENT"),
        (c("_dup") & c("member_key").isNotNull(), "DUPLICATE_KEY_IN_BATCH"),
        (c("_reused"), "MEMBER_ID_REUSED"),
    ]

    return (df
            .withColumn("dq_errors", when(c("malformed"), lit("MALFORMED_LINE")).otherwise(_codes(errors)))
            .withColumn("dq_warnings", when(c("malformed"), lit("")).otherwise(_codes(warnings)))
            .drop("_dup", "_reused"))
