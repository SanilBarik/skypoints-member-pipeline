"""Bronze layer: Auto Loader picks up new files from the landing volume and appends them
untouched to the raw Delta tables. Databricks only (needs cloudFiles).

trigger(availableNow=True) = process everything that is new, then stop. It can be run as
a scheduled job, and it is also the only trigger serverless compute accepts.
"""

from pyspark.sql.functions import *
from .config import CHECKPOINTS, LANDING, T_RAW_COUNTRY, T_RAW_MEMBER, T_RAW_REDEMPTION, snake
from .redemptions import REDEMPTION_SCHEMA

def _meta():
    # row_id is added in _write (see below): monotonically_increasing_id() is not
    # supported on streaming DataFrames.
    return [col("_metadata.file_name").alias("source_file"),
            current_timestamp().alias("ingested_at")]

def _write(df, table, name):
    # Inside foreachBatch every micro-batch is a plain batch DataFrame, so
    # monotonically_increasing_id() works there and keeps "order of the line inside
    # its file", which the staging code uses as the later-line-wins tie breaker.
    def add_row_id(batch_df, _):
        out = batch_df.withColumn("row_id", monotonically_increasing_id())
        cols = [c for c in out.columns if c != "ingested_at"] + ["ingested_at"]  # raw table column order
        out.select(*cols).write.mode("append").saveAsTable(table)
    q = (df.writeStream
           .foreachBatch(add_row_id)
           .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
           .trigger(availableNow=True)
           .start())
    q.awaitTermination()

def ingest_master(spark):
    df = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "text")
          .load(f"{LANDING}/members")
          .select("value", *_meta()))
    _write(df, T_RAW_MEMBER, "bronze_members")

def ingest_country(spark, code):
    """AUS / USA / IND csv files. Everything is read as string (no type guessing)."""
    df = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "csv")
          .option("header", True)
          .option("cloudFiles.inferColumnTypes", False)
          .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/schema_{code.lower()}")
          .load(f"{LANDING}/{code.lower()}"))
    df = df.select(*[col(f"`{c}`").alias(snake(c)) for c in df.columns if c != "_rescued_data"], *_meta())
    _write(df, T_RAW_COUNTRY[code], f"bronze_{code.lower()}")

def ingest_redemptions(spark, multiline=False):
    """One JSON record per line. Use multiline=True if a file holds one pretty-printed object."""
    df = (spark.readStream.format("cloudFiles")
          .option("cloudFiles.format", "json")
          .option("multiLine", multiline)
          .schema(REDEMPTION_SCHEMA)
          .load(f"{LANDING}/redemptions")
          .select("member_id", "feed_date", "redemptions", *_meta()))
    _write(df, T_RAW_REDEMPTION, "bronze_redemptions")
