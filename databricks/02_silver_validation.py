# Databricks notebook source
# MAGIC %md
# MAGIC # Silver validation and quarantine
# MAGIC Enforces core order rules, records rejection reasons, and deduplicates deterministically.
# MAGIC In production, include a source sequence/version column as a tie-breaker.

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_TABLE = "retail_dev.bronze.orders_raw"
SILVER_TABLE = "retail_dev.silver.orders"
QUARANTINE_TABLE = "retail_dev.silver.orders_quarantine"

source = spark.table(BRONZE_TABLE)

typed = (
    source
    .withColumn("order_id", F.trim("order_id"))
    .withColumn("customer_id", F.trim("customer_id"))
    .withColumn("store_id", F.trim("store_id"))
    .withColumn("sku", F.upper(F.trim("sku")))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("unit_price", F.col("unit_price").cast("decimal(12,2)"))
    .withColumn("order_ts", F.to_timestamp("order_timestamp"))
)

checked = typed.withColumn(
    "rejection_reason",
    F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), "MISSING_ORDER_ID")
     .when(F.col("sku").isNull() | (F.col("sku") == ""), "MISSING_SKU")
     .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "INVALID_QUANTITY")
     .when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), "INVALID_UNIT_PRICE")
     .when(F.col("order_ts").isNull(), "INVALID_ORDER_TIMESTAMP")
)

rejected = checked.filter(F.col("rejection_reason").isNotNull())
valid = checked.filter(F.col("rejection_reason").isNull())

(rejected.write.format("delta").mode("append").saveAsTable(QUARANTINE_TABLE))

window = Window.partitionBy("order_id").orderBy(
    F.col("order_ts").desc(),
    F.col("_ingested_at_utc").desc()
)
deduplicated = (
    valid.withColumn("_rn", F.row_number().over(window))
         .filter(F.col("_rn") == 1)
         .drop("_rn", "rejection_reason")
         .withColumn("net_amount", F.col("quantity") * F.col("unit_price"))
         .withColumn("_processed_at_utc", F.current_timestamp())
)

(deduplicated.write.format("delta").mode("append").saveAsTable(SILVER_TABLE))

print(f"Valid rows: {deduplicated.count()}; rejected rows: {rejected.count()}")
