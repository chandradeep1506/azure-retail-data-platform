# Databricks notebook source
# MAGIC %md
# MAGIC # Silver validation and quarantine
# MAGIC Applies quality rules, records metrics, quarantines rejects, and MERGEs valid orders.
# MAGIC A configurable reject-ratio threshold can fail the task and trigger workflow retries/alerts.

# COMMAND ----------
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from retail_transformations import build_silver
from pipeline_support import emit_event, get_logger, get_widget_value

logger = get_logger("retail.silver")
BRONZE_TABLE = get_widget_value(dbutils, "bronze_table", "retail_dev.bronze.orders_raw")
SILVER_TABLE = get_widget_value(dbutils, "silver_table", "retail_dev.silver.orders")
QUARANTINE_TABLE = get_widget_value(dbutils, "quarantine_table", "retail_dev.silver.orders_quarantine")
PIPELINE_RUN_ID = get_widget_value(dbutils, "pipeline_run_id", "manual")
MAX_REJECT_RATIO = float(get_widget_value(dbutils, "max_reject_ratio", "0.10"))

emit_event(logger, "silver_started", run_id=PIPELINE_RUN_ID,
           source_table=BRONZE_TABLE, target_table=SILVER_TABLE)

source = spark.table(BRONZE_TABLE)
silver_batch, rejected = build_silver(source)
source_count = source.count()
valid_count = silver_batch.count()
rejected_count = rejected.count()
reject_ratio = (rejected_count / source_count) if source_count else 0.0

emit_event(logger, "silver_quality_metrics", run_id=PIPELINE_RUN_ID,
           source_rows=source_count, valid_rows=valid_count,
           rejected_rows=rejected_count, reject_ratio=reject_ratio,
           max_reject_ratio=MAX_REJECT_RATIO)

(rejected.withColumn("_pipeline_run_id", F.lit(PIPELINE_RUN_ID))
 .withColumn("_quarantined_at_utc", F.current_timestamp())
 .write.format("delta").mode("append").saveAsTable(QUARANTINE_TABLE))

if spark.catalog.tableExists(SILVER_TABLE):
    target = DeltaTable.forName(spark, SILVER_TABLE)
    (target.alias("t").merge(silver_batch.alias("s"), "t.order_id = s.order_id")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
else:
    silver_batch.write.format("delta").mode("overwrite").saveAsTable(SILVER_TABLE)

if reject_ratio > MAX_REJECT_RATIO:
    emit_event(logger, "silver_quality_threshold_exceeded", run_id=PIPELINE_RUN_ID,
               reject_ratio=reject_ratio, threshold=MAX_REJECT_RATIO)
    raise ValueError(
        f"Rejected row ratio {reject_ratio:.2%} exceeds configured threshold "
        f"{MAX_REJECT_RATIO:.2%}"
    )

emit_event(logger, "silver_completed", run_id=PIPELINE_RUN_ID,
           valid_rows=valid_count, rejected_rows=rejected_count)
print(f"Silver merge completed: {SILVER_TABLE}; valid={valid_count}; rejected={rejected_count}")
