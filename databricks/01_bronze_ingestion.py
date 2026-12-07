# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze ingestion - retail orders
# MAGIC Parameterised batch ingestion with structured operational events.
# MAGIC A deterministic payload hash supports replay-safe ingestion of the same source file.

# COMMAND ----------
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from pipeline_support import emit_event, get_logger, get_widget_value

logger = get_logger("retail.bronze")
SOURCE_PATH = get_widget_value(dbutils, "source_path", "/Volumes/retail_dev/landing/orders/")
BRONZE_TABLE = get_widget_value(dbutils, "bronze_table", "retail_dev.bronze.orders_raw")
PIPELINE_RUN_ID = get_widget_value(dbutils, "pipeline_run_id", "manual")
PIPELINE_ENV = get_widget_value(dbutils, "environment", "dev")

emit_event(logger, "bronze_started", run_id=PIPELINE_RUN_ID, environment=PIPELINE_ENV,
           source_path=SOURCE_PATH, target_table=BRONZE_TABLE)

raw = (spark.read.option("header", True).option("mode", "PERMISSIVE").csv(SOURCE_PATH))
payload_columns = sorted(raw.columns)
bronze = (
    raw.withColumn("_source_file", F.input_file_name())
       .withColumn("_record_hash", F.sha2(F.to_json(F.struct(*[F.col(c) for c in payload_columns])), 256))
       .withColumn("_ingested_at_utc", F.current_timestamp())
       .withColumn("_ingestion_date", F.to_date("_ingested_at_utc"))
       .withColumn("_pipeline_run_id", F.lit(PIPELINE_RUN_ID))
       .withColumn("_environment", F.lit(PIPELINE_ENV))
)

if spark.catalog.tableExists(BRONZE_TABLE):
    target = DeltaTable.forName(spark, BRONZE_TABLE)
    (
        target.alias("t")
        .merge(bronze.alias("s"),
               "t._source_file = s._source_file AND t._record_hash = s._record_hash")
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    bronze.write.format("delta").mode("overwrite").partitionBy("_ingestion_date").saveAsTable(BRONZE_TABLE)

input_count = raw.count()
emit_event(logger, "bronze_completed", run_id=PIPELINE_RUN_ID,
           input_rows=input_count, target_table=BRONZE_TABLE)
print(f"Bronze ingestion completed: {BRONZE_TABLE}; input rows: {input_count}")
