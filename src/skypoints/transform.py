from pyspark.sql.functions import *
from pyspark.sql import Window

from .config import (COUNTRY_ALIASES, DATE_COLUMNS, MASTER_DATES, NULL_TOKENS,
                     SOURCES, STALE_AFTER_DAYS, snake)

RAW_COLUMNS = ["member_id", "member_name", "tier_code", "agent_name", "state", "country",
               "dob", "enrollment_date", "last_flight_date", "is_active", "member_type"]
META_COLUMNS = ["source_system", "source_file", "row_id", "ingested_at", "malformed"]

DT_NAME = {"enrollment_date": "enrollment_dt", "last_flight_date": "last_flight_dt", "dob": "dob_dt"}


def clean(col):
    """Trim, drop the time part excel adds, and turn NULL / N/A / '' into a real null."""
    s = trim(regexp_replace(col.cast("string"), r"\s00:00:00$", ""))
    return when(upper(s).isin(*NULL_TOKENS), lit(None).cast("string")).otherwise(s)


# ---------------------------------------------------------------- bronze -> common layout
def master_to_canonical(df):
    """|H| header and |D| detail lines. Lines with the wrong number of fields are kept
    and marked malformed, so they show up as rejects instead of disappearing."""
    p = col("_p")

    def at(i):  # null instead of an error when the line is too short
        return try_element_at(p, lit(i + 1))

    df = (df.filter(trim("value") != "")
            .withColumn("_p", split("value", r"\|", -1))
            .withColumn("_n", size(p))
            .withColumn("_tag", at(1)))
    df = df.filter(~coalesce(col("_tag") == "H", lit(False)))       # header line out

    # the line starts with '|' so field 0 is empty; 10 data fields -> 12 pieces
    # (a trailing pipe gives 13)
    ok = (col("_tag") == "D") & ((col("_n") == 12) | ((col("_n") == 13) & (at(12) == "")))
    ok = coalesce(ok, lit(False))

    def field(i):
        return when(ok, clean(at(i)))

    return df.select(
        field(3).alias("member_id"), field(2).alias("member_name"), field(6).alias("tier_code"),
        field(7).alias("agent_name"), field(8).alias("state"), field(9).alias("country"),
        field(10).alias("dob"), field(4).alias("enrollment_date"), field(5).alias("last_flight_date"),
        field(11).alias("is_active"), lit(None).cast("string").alias("member_type"),
        lit("MASTER").alias("source_system"), "source_file", "row_id", "ingested_at",
        (~ok).alias("malformed"),
    )


def country_to_canonical(df, code):
    """AUS / USA / IND files: rename their columns to the common names."""
    spec = SOURCES[code]
    have = {snake(c) for c in df.columns}
    missing = [c for c in spec["columns"] if c not in have]
    if missing:
        raise ValueError(f"{code} file is missing expected columns: {missing}")

    cols = {canon: clean(col(src)) for src, canon in spec["columns"].items()}
    cols["country"] = lit(spec["country"])
    out = [cols.get(c, lit(None).cast("string")).alias(c) for c in RAW_COLUMNS]
    return df.select(*out, lit(code).alias("source_system"), "source_file", "row_id",
                     "ingested_at", lit(False).alias("malformed"))


# ---------------------------------------------------------------- parsing
def parse_dates(df):
    """Adds enrollment_dt / last_flight_dt / dob_dt. Each source has its own layout and
    anything that does not match becomes NULL (try_to_timestamp never throws)."""
    rules = {"MASTER": MASTER_DATES, **{k: v["dates"] for k, v in SOURCES.items()}}
    # the loop variable must not be called `col` (pyspark's column builder is used inside)
    for date_col in DATE_COLUMNS:
        expr = None
        for system, layout in rules.items():
            if date_col not in layout:
                continue
            pattern, pad = layout[date_col]
            c = col(date_col) if not pad else lpad(col(date_col), pad, "0")
            parsed = try_to_timestamp(c, lit(pattern)).cast("date")
            expr = when(col("source_system") == system, parsed) if expr is None \
                else expr.when(col("source_system") == system, parsed)
        df = df.withColumn(DT_NAME[date_col], expr)
    return df


def add_keys_and_country(df):
    """member_key: the master feed has global ids, the country files only have ids that
    are unique inside their own file, so those get a prefix (AUS:1)."""
    key = (when(col("member_id").isNull(), lit(None).cast("string"))
            .when(col("source_system") == "MASTER", col("member_id"))
            .otherwise(concat_ws(":", "source_system", "member_id")))
    country = coalesce(*[when(upper("country").isin(*aliases), lit(code))
                          for code, aliases in COUNTRY_ALIASES.items()])
    return df.withColumn("member_key", key).withColumn("country_code", country)


def add_file_date(df):
    """File date comes from the name (members_20240115.txt). Files without one
    (AUS.csv ...) get the day they were ingested."""
    digits = regexp_extract("source_file", r"(20\d{2}(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01]))", 1)
    from_name = try_to_timestamp(digits, lit("yyyyMMdd")).cast("date")
    return df.withColumn("file_date", coalesce(from_name, col("ingested_at").cast("date")))


def add_derived(df, as_of):
    """Age in completed years, days since last flight, Stale_Member flag."""
    today = lit(str(as_of)).cast("date")
    return (df
            .withColumn("age", floor(months_between(today, col("dob_dt")) / 12).cast("int"))
            .withColumn("days_since_flight", datediff(today, col("last_flight_dt")))
            .withColumn("stale_member", col("days_since_flight") > STALE_AFTER_DAYS))


# ---------------------------------------------------------------- latest record wins
def newest_first():
    return [col("file_date").desc(), col("source_file").desc(), col("row_id").desc()]


def latest_per_member(df):
    """One row per member: newest file wins, inside a file the later line wins."""
    w = Window.partitionBy("member_key").orderBy(*newest_first())
    return df.withColumn("_rn", row_number().over(w)).filter("_rn = 1").drop("_rn")


def plan_changes(clean_rows, registry):
    """Rows that really have to be written to the country tables.

    registry = one row per member (member_key, country_code, file_date, source_file, row_id)
    describing the record that is currently loaded. A row is dropped when the registry already
    holds something newer, and prior_country_code tells us which table has to lose the old row
    (same country = update, different country = the member moved).
    """
    reg = registry.select(
        "member_key",
        col("country_code").alias("prior_country_code"),
        col("file_date").alias("_r_date"),
        col("source_file").alias("_r_file"),
        col("row_id").alias("_r_row"),
    )
    joined = latest_per_member(clean_rows).join(reg, "member_key", "left")
    newer = (col("_r_date").isNull()
             | (col("file_date") > col("_r_date"))
             | ((col("file_date") == col("_r_date")) & (col("source_file") > col("_r_file")))
             | ((col("file_date") == col("_r_date")) & (col("source_file") == col("_r_file"))
                & (col("row_id") > col("_r_row"))))
    return joined.filter(newer).drop("_r_date", "_r_file", "_r_row")
