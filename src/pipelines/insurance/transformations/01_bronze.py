"""BRONZE - raw landing, exactly as received, plus audit columns.

* Incremental: Auto Loader (cloudFiles) only ever reads files it has not seen.
* Schema evolution: new source columns are added automatically (addNewColumns);
  values that do not fit the schema land in _rescued_data instead of being lost.
* Everything stays STRING here. Typing and cleansing happen in silver so a bad
  value can never fail ingestion.
"""
import re

from pyspark import pipelines as dp
from pyspark.sql import functions as F


def _clean_column_name(name: str) -> str:
    """'Customer ID' -> 'customer_id', 'State or Province' -> 'state_or_province'.
    Audit / rescued columns that start with an underscore are left alone."""
    if name.startswith("_"):
        return name
    return re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()


@dp.table(
    name="bronze_customer_insurance",
    comment="Raw customer + policy records from every regional source file (append-only, all STRING).",
    table_properties={"quality": "bronze"},
)
def bronze_customer_insurance():
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("pathGlobFilter", "*.csv")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(spark.conf.get("source_path"))
    )

    # Capture file metadata BEFORE renaming the data columns.
    with_audit = raw.select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_file_modified_ts"),
        F.current_timestamp().alias("_ingest_ts"),
        F.regexp_extract(F.col("_metadata.file_path"), r"/(day\d+)/", 1).alias("_batch_day"),
    )

    # Dynamic rename keeps this working when the source adds new columns.
    return with_audit.toDF(*[_clean_column_name(c) for c in with_audit.columns])
