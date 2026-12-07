# Databricks notebook source
# MAGIC %md
# MAGIC # Gold sales aggregation
# MAGIC Builds a daily store/SKU/currency aggregate from validated Silver orders.
# MAGIC This reference notebook performs a full Gold refresh to keep removed/changed
# MAGIC source groups from lingering. Replace with a scoped incremental MERGE for large datasets.

# COMMAND ----------
from pyspark.sql import functions as F
from retail_transformations import build_gold

SILVER_TABLE = "retail_dev.silver.orders"
GOLD_TABLE = "retail_dev.gold.daily_store_sku_sales"

silver = spark.table(SILVER_TABLE)
gold = build_gold(silver)

(
    gold.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_TABLE)
)
display(gold.orderBy(F.col("order_date").desc(), "store_id", "sku"))
