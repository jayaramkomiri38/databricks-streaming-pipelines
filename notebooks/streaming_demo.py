# Databricks notebook source
# MAGIC %md
# MAGIC # Streaming Demo Notebook
# MAGIC Demonstrates streaming data processing with Databricks

# COMMAND

from pyspark.sql.functions import from_json, schema_of_json, col, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# COMMAND

print("Starting Streaming Demo")
spark = SparkSession.getActiveSession()

# COMMAND

# MAGIC %md
# MAGIC ## Define Schema

# COMMAND

schema = StructType([
    StructField("event_id", StringType()),
    StructField("timestamp", TimestampType()),
    StructField("event_type", StringType()),
    StructField("value", DoubleType()),
    StructField("user_id", StringType())
])

print("Schema defined")

# COMMAND

# MAGIC %md
# MAGIC ## Read from Kafka

# COMMAND

df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "events") \
    .option("startingOffsets", "latest") \
    .load()

print(f"Kafka stream schema: {df_kafka.printSchema()}")

# COMMAND

# MAGIC %md
# MAGIC ## Parse JSON and Add Watermark

# COMMAND

df_parsed = df_kafka.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

df_watermarked = df_parsed.withWatermark("timestamp", "10 minutes")

print("Stream watermarked with 10 minute delay")

# COMMAND

# MAGIC %md
# MAGIC ## Aggregate with Window

# COMMAND

from pyspark.sql.functions import window, count, sum as spark_sum, avg

df_agg = df_watermarked.groupBy(
    window(col("timestamp"), "1 minute"),
    col("event_type")
).agg(
    count("*").alias("event_count"),
    spark_sum("value").alias("total_value"),
    avg("value").alias("avg_value")
)

print("Aggregation window defined: 1 minute")

# COMMAND

# MAGIC %md
# MAGIC ## Write Stream to Delta

# COMMAND

query = df_agg.writeStream \
    .format("delta") \
    .mode("append") \
    .option("checkpointLocation", "/mnt/data/checkpoints/streaming_demo") \
    .option("path", "/mnt/data/streaming_output") \
    .trigger(processingTime="30 seconds") \
    .queryName("streaming_demo") \
    .start()

print(f"Streaming query started: {query.name}")
print(f"Status: {query.status}")

# COMMAND

# MAGIC %md
# MAGIC ## Monitor Stream

# COMMAND

for i in range(5):
    print(f"\nStatus check {i+1}:")
    print(f"Is active: {query.isActive}")
    print(f"Recent progress: {query.recentProgress[-1] if query.recentProgress else 'No progress yet'}")
    import time
    time.sleep(5)
