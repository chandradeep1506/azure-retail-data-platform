# Databricks notebook source
# MAGIC %md
# MAGIC # Gold sales aggregation
# MAGIC Builds a daily store/SKU sales aggregate from the validated Silver order table.

# COMMAND ----------
from pyspark.sql import functions as F

SILVER_TABLE = "retail_dev.silver.orders"
GOLD_TABLE = "retail_dev.gold.daily_store_sku_sales"

silver = spark.table(SILVER_TABLE)

gold = (
    silver
    .withColumn("order_date", F.to_date("order_ts"))
    .groupBy("order_date", "store_id", "sku", "currency")
    .agg(
        F.sum("quantity").alias("units_sold"),
        F.sum("net_amount").alias("gross_sales"),
        F.countDistinct("order_id").alias("order_count")
    )
    .withColumn("_refreshed_at_utc", F.current_timestamp())
)

# For a production incremental model, use Delta MERGE with a defined business key.
(gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_TABLE))
display(gold.orderBy(F.col("order_date").desc(), "store_id", "sku"))
