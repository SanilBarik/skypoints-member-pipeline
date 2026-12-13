"""Writes to the Delta tables. Databricks only (needs the delta package).

Silver (staging) and gold (country tables) are both streams with
trigger(availableNow=True) + foreachBatch: the checkpoint remembers what was already
processed, so a re-run does not load anything twice and only new data is read.
"""

import datetime
from delta.tables import DeltaTable
from pyspark.sql.functions import *
from . import redemptions as rx
from .config import (CHECKPOINTS, COUNTRY_TABLES, T_RAW_COUNTRY, T_RAW_MEMBER, T_RAW_REDEMPTION,
                     T_REDEMPTION, T_REGISTRY, T_STG_MEMBER, T_STG_REDEMPTION, T_TMP_APPLY)
from .pipeline import CORE_COLUMNS, build_silver
from .transform import country_to_canonical, master_to_canonical, plan_changes

REGISTRY_COLUMNS = ["member_key", "country_code", "file_date", "source_file", "row_id"]

def _today():
    return datetime.date.today().isoformat()

def _run(stream_df, name, fn):
    q = (stream_df.writeStream
         .foreachBatch(fn)
         .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
         .trigger(availableNow=True)
         .start())
    q.awaitTermination()

# ------------------------------------------------------------------ bronze -> staging
def bronze_to_silver(spark, as_of=None):
    as_of = as_of or _today()

    def master(batch, _id):
        build_silver([master_to_canonical(batch)], as_of).write.mode("append").saveAsTable(T_STG_MEMBER)

    _run(spark.readStream.table(T_RAW_MEMBER), "silver_members", master)

    for code, table in T_RAW_COUNTRY.items():
        def country(batch, _id, code=code):
            build_silver([country_to_canonical(batch, code)], as_of) \
                .write.mode("append").saveAsTable(T_STG_MEMBER)

        _run(spark.readStream.table(table), f"silver_{code.lower()}", country)

# ------------------------------------------------------------------ staging -> country tables
def _split_batch(spark):
    def split(batch, _id):
        clean = batch.filter(col("dq_errors") == "")
        # keep the plan in a small table: the registry is updated at the end, and we do not
        # want the plan to be recalculated against an already updated registry
        plan_changes(clean, spark.table(T_REGISTRY)).write.mode("overwrite") \
            .option("overwriteSchema", "true").saveAsTable(T_TMP_APPLY)
        apply = spark.table(T_TMP_APPLY)

        # 1. write the new version into its country table
        for code, table in COUNTRY_TABLES.items():
            rows = apply.filter(col("country_code") == code).select(*CORE_COLUMNS)
            (DeltaTable.forName(spark, table).alias("t")
             .merge(rows.alias("s"), "t.member_key = s.member_key")
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

        # 2. members who moved: remove the old row from the country they left
        for code, table in COUNTRY_TABLES.items():
            moved = apply.filter((col("prior_country_code") == code) & (col("country_code") != code))
            (DeltaTable.forName(spark, table).alias("t")
             .merge(moved.select("member_key").alias("s"), "t.member_key = s.member_key")
             .whenMatchedDelete().execute())

        # 3. registry last. If the job dies before this point, the next run plans the same
        #    changes again and steps 1 and 2 are safe to repeat.
        (DeltaTable.forName(spark, T_REGISTRY).alias("r")
         .merge(apply.select(*REGISTRY_COLUMNS).alias("a"), "r.member_key = a.member_key")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    return split

def silver_to_country(spark):
    _run(spark.readStream.table(T_STG_MEMBER), "gold_members", _split_batch(spark))

# ------------------------------------------------------------------ redemptions
def redemptions_to_silver(spark):
    def stage(batch, _id):
        flat = rx.flatten(batch)
        rx.add_dq(flat, spark.table(T_REGISTRY)).write.mode("append").saveAsTable(T_STG_REDEMPTION)

    _run(spark.readStream.table(T_RAW_REDEMPTION), "silver_redemptions", stage)

def redemptions_to_gold(spark):
    def merge(batch, _id):
        newest = rx.latest_per_txn(batch.filter(col("dq_errors") == "")).select(*rx.CORE_COLUMNS)
        (DeltaTable.forName(spark, T_REDEMPTION).alias("t")
         .merge(newest.alias("s"), "t.txn_id = s.txn_id")
         .whenMatchedUpdateAll(condition="s.feed_date >= t.feed_date")   # an older feed never overwrites a newer one
         .whenNotMatchedInsertAll().execute())

    _run(spark.readStream.table(T_STG_REDEMPTION), "gold_redemptions", merge)
