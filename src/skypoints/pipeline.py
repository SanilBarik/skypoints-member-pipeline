"""bronze (common layout) -> staging rows with derived columns and dq flags."""
from pyspark.sql.functions import *
from functools import reduce   # after the star import: pyspark also exports a reduce(),
                               # which would shadow functools.reduce in build_silver
from .transform import add_derived, add_file_date, add_keys_and_country, parse_dates
from .validate import add_dq

STAGING_COLUMNS = ["member_key", "member_id", "member_name", "tier_code", "agent_name", "state",
                   "country_code", "dob", "enrollment_date", "last_flight_date", "is_active",
                   "member_type", "age", "days_since_flight", "stale_member",
                   "source_system", "source_file", "row_id", "file_date", "ingested_at",
                   "dq_errors", "dq_warnings"]

# what goes to the country tables (staging minus the dq columns)
CORE_COLUMNS = [c for c in STAGING_COLUMNS if not c.startswith("dq_")]

def build_silver(frames, as_of):
    """frames = one or more DataFrames already in the common layout (master_to_canonical /
    country_to_canonical). Returns rows ready for stg_member."""
    df = reduce(lambda a, b: a.unionByName(b), frames)
    df = parse_dates(df)
    df = add_keys_and_country(df)
    df = add_file_date(df)
    df = add_derived(df, as_of)
    df = add_dq(df, as_of)
    # the typed dates replace the raw strings
    return (df.drop("dob", "enrollment_date", "last_flight_date")
              .withColumnRenamed("dob_dt", "dob")
              .withColumnRenamed("enrollment_dt", "enrollment_date")
              .withColumnRenamed("last_flight_dt", "last_flight_date")
              .select(*STAGING_COLUMNS))
