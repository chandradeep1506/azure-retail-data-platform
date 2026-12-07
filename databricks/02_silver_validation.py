# Databricks notebook source
# MAGIC %md
# MAGIC # Silver validation and quarantine
# MAGIC Applies reusable quality rules, quarantines rejected records, deduplicates the current batch,
# MAGIC and MERGEs by order_id so rerunning a batch does not append duplicate valid orders.
# MAGIC The sample contract uses order timestamp and ingestion timestamp as tie-breakers. Production
# MAGIC sources should provide a monotonic source version/sequence and explicit delete semantics.

# COMMAND ----------
from delta.tables import DeltaTable
from retail_transformations import build_silver

BRONZE_TABLE = "retail_dev.bronze.orders_raw"
SILVER_TABLE = "retail_dev.silver.orders"
QUARANTINE_TABLE = "retail_dev.silver.orders_quarantine"

source = spark.table(BRONZE_TABLE)
silver_batch, rejected = build_silver(source)

# Quarantine is append-only in this reference implementation. Add a stable
# rejection/event key and MERGE if the source batch can be replayed.
(rejected.write.format("delta").mode("append").saveAsTable(QUARANTINE_TABLE))

if spark.catalog.tableExists(SILVER_TABLE):
    target = DeltaTable.forName(spark, SILVER_TABLE)
    (
        target.alias("t")
        .merge(silver_batch.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    silver_batch.write.format("delta").mode("overwrite").saveAsTable(SILVER_TABLE)

print(f"Silver merge completed: {SILVER_TABLE}")
print(f"Current batch valid rows: {silver_batch.count()}; rejected rows: {rejected.count()}")
