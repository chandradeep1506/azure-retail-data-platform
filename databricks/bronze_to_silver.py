"""Illustrative Bronze-to-Silver transformation for synthetic retail orders.

Run in a Spark environment after setting the input and output paths.
This example intentionally avoids hard-coded cloud credentials.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType, StructField, StructType, TimestampType
)

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("store_id", StringType(), True),
    StructField("order_timestamp", TimestampType(), True),
    StructField("sku", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DecimalType(12, 2), True),
    StructField("currency", StringType(), True),
    StructField("channel", StringType(), True),
])


def transform_orders(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid_orders, rejected_orders) with explicit rejection reasons."""
    normalised = (
        raw.withColumn("order_id", F.trim("order_id"))
        .withColumn("sku", F.upper(F.trim("sku")))
        .withColumn("channel", F.upper(F.trim("channel")))
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("decimal(12,2)"))
    )

    checked = normalised.withColumn(
        "rejection_reason",
        F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), "MISSING_ORDER_ID")
        .when(F.col("sku").isNull() | (F.col("sku") == ""), "MISSING_SKU")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "INVALID_QUANTITY")
        .when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), "INVALID_UNIT_PRICE")
        .when(F.col("order_timestamp").isNull(), "INVALID_ORDER_TIMESTAMP")
    )

    rejected = checked.filter(F.col("rejection_reason").isNotNull())
    valid = checked.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")

    # Deterministic deduplication: latest event timestamp wins.
    # For production, define a source sequence/version tie-breaker as well.
    from pyspark.sql.window import Window
    w = Window.partitionBy("order_id").orderBy(F.col("order_timestamp").desc())
    valid = (
        valid.withColumn("_row_number", F.row_number().over(w))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
        .withColumn("net_amount", F.col("quantity") * F.col("unit_price"))
        .withColumn("processed_at_utc", F.current_timestamp())
    )
    return valid, rejected


if __name__ == "__main__":
    input_path = "sample-data/retail_orders.csv"
    raw_orders = spark.read.schema(ORDER_SCHEMA).option("header", True).csv(input_path)
    silver_orders, rejected_orders = transform_orders(raw_orders)
    silver_orders.show(truncate=False)
    rejected_orders.select("order_id", "rejection_reason").show(truncate=False)
