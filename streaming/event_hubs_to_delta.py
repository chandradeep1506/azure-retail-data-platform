"""Illustrative Event Hubs -> Delta Bronze streaming consumer.

Configure the Event Hubs Kafka endpoint and credentials through a secret scope
or workload identity integration supported by your runtime. Never commit secrets.
"""
import json
import os
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType, StringType

EVENT_HUBS_BOOTSTRAP = os.environ["EVENT_HUBS_BOOTSTRAP"]
EVENT_HUB_NAME = os.environ["EVENT_HUB_NAME"]
KAFKA_SASL_JAAS_CONFIG = os.environ["KAFKA_SASL_JAAS_CONFIG"]
CHECKPOINT_PATH = os.environ["CHECKPOINT_PATH"]
BRONZE_PATH = os.environ["BRONZE_PATH"]

# Event Hubs exposes a Kafka-compatible endpoint. Authentication configuration
# varies by selected auth method and must be supplied securely at runtime.
kafka_options = {
    "kafka.bootstrap.servers": EVENT_HUBS_BOOTSTRAP,
    "subscribe": EVENT_HUB_NAME,
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": KAFKA_SASL_JAAS_CONFIG,
    "startingOffsets": "latest",
    "failOnDataLoss": "false"
}

events = (
    spark.readStream.format("kafka")
    .options(**kafka_options)
    .load()
)

envelope_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_version", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("producer", StringType(), True),
    StructField("correlation_id", StringType(), True),
    StructField("payload", StringType(), True)
])

parsed = (
    events.select(
        F.col("key").cast("string").alias("message_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("timestamp").alias("broker_timestamp"),
        F.col("partition"),
        F.col("offset")
    )
    .withColumn("event", F.from_json("raw_value", envelope_schema))
    .select(
        "message_key", "raw_value", "broker_timestamp", "partition", "offset",
        F.col("event.event_id").alias("event_id"),
        F.col("event.event_type").alias("event_type"),
        F.col("event.event_version").alias("event_version"),
        F.to_timestamp(F.col("event.event_time")).alias("event_time"),
        F.col("event.producer").alias("producer"),
        F.col("event.correlation_id").alias("correlation_id"),
        F.current_timestamp().alias("ingested_at_utc")
    )
)

query = (
    parsed.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .option("path", BRONZE_PATH)
    .start()
)

query.awaitTermination()
