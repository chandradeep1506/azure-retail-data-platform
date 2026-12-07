# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingestion - retail orders
# MAGIC Reads the synthetic CSV contract and persists an append-only Delta Bronze table.
# MAGIC Configure paths and catalog/schema for your workspace before running.

# COMMAND ----------
from pyspark.sql import functions as F

# Replace these defaults with job parameters / widgets in your workspace.
SOURCE_PATH = "/Volumes/retail_dev/landing/orders/"
BRONZE_TABLE = "retail_dev.bronze.orders_raw"

raw = (
    spark.read
    .option("header", True)
    .option("mode", "PERMISSIVE")
    .csv(SOURCE_PATH)
)

bronze = (
    raw.withColumn("_source_file", F.input_file_name())
       .withColumn("_ingested_at_utc", F.current_timestamp())
       .withColumn("_ingestion_date", F.to_date("_ingested_at_utc"))
)

(
    bronze.write
    .format("delta")
    .mode("append")
    .partitionBy("_ingestion_date")
    .saveAsTable(BRONZE_TABLE)
)

print(f"Bronze ingestion completed: {BRONZE_TABLE}")
