"""Read files straight from a path (used by tests and for quick looks).

On Databricks the same "bronze" shape is produced by Auto Loader (see ingest.py),
so everything after this point is the same code.

  master bronze   : value, source_file, row_id, ingested_at
  country bronze  : <header columns in snake_case>, source_file, row_id, ingested_at
"""
from pyspark.sql.functions import *

from .config import snake


def _meta(df, ingested_at):
    return df.select(
        "*",
        col("_metadata.file_name").alias("source_file"),
        monotonically_increasing_id().alias("row_id"),   # order of lines inside a file
        lit(ingested_at).cast("timestamp").alias("ingested_at"),
    )


def read_master(spark, path, ingested_at):
    """Master feed as raw text lines. Parsing happens later so a bad line is never lost."""
    return _meta(spark.read.text(path), ingested_at)


def read_country(spark, path, ingested_at):
    df = spark.read.option("header", True).option("inferSchema", False).csv(path)
    df = _meta(df, ingested_at)
    meta = {"source_file", "row_id", "ingested_at"}
    return df.toDF(*[c if c in meta else snake(c) for c in df.columns])
