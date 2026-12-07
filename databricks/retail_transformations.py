"""Reusable PySpark transformations for the synthetic retail data platform.

This module contains transformations only; table I/O and Delta writes stay in
the notebooks so the logic can be tested independently.
"""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window


def build_silver(source: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid_deduplicated_orders, rejected_orders).

    The latest order timestamp wins; ingestion timestamp is the deterministic
    tie-breaker available in this sample contract.
    """
    typed = (
        source
        .withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("store_id", F.trim(F.col("store_id")))
        .withColumn("sku", F.upper(F.trim(F.col("sku"))))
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

    window = Window.partitionBy("order_id").orderBy(
        F.col("order_ts").desc(),
        F.col("_ingested_at_utc").desc()
    )
    silver = (
        valid.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "rejection_reason")
        .withColumn("net_amount", F.col("quantity") * F.col("unit_price"))
        .withColumn("_processed_at_utc", F.current_timestamp())
    )
    return silver, rejected


def build_gold(silver: DataFrame) -> DataFrame:
    """Aggregate validated orders to daily store/SKU/currency sales."""
    return (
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
