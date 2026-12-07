# Databricks notebook source
# MAGIC %md
# MAGIC # Gold sales aggregation
# MAGIC Full-refresh aggregate with run metadata and structured start/completion events.
# MAGIC The refresh strategy is intentional for correctness in this reference implementation.

# COMMAND ----------
from pyspark.sql import functions as F
from retail_transformations import build_gold
from pipeline_support import emit_event, get_logger, get_widget_value

logger = get_logger("retail.gold")
SILVER_TABLE = get_widget_value(dbutils, "silver_table", "retail_dev.silver.orders")
GOLD_TABLE = get_widget_value(dbutils, "gold_table", "retail_dev.gold.daily_store_sku_sales")
PIPELINE_RUN_ID = get_widget_value(dbutils, "pipeline_run_id", "manual")

emit_event(logger, "gold_started", run_id=PIPELINE_RUN_ID,
           source_table=SILVER_TABLE, target_table=GOLD_TABLE)
silver = spark.table(SILVER_TABLE)
gold = build_gold(silver).withColumn("_pipeline_run_id", F.lit(PIPELINE_RUN_ID))

(gold.write.format("delta").mode("overwrite")
 .option("overwriteSchema", "true").saveAsTable(GOLD_TABLE))

output_count = gold.count()
emit_event(logger, "gold_completed", run_id=PIPELINE_RUN_ID,
           output_rows=output_count, target_table=GOLD_TABLE)
display(gold.orderBy(F.col("order_date").desc(), "store_id", "sku"))
