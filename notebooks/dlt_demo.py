# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Live Tables Demo
# MAGIC Demonstrates Delta Live Tables pipeline creation

# COMMAND

import dlt
from pyspark.sql.functions import col, current_timestamp, from_json

# COMMAND

# MAGIC %md
# MAGIC ## Bronze Layer - Raw Data

# COMMAND

@dlt.table(
    name="bronze_events",
    comment="Raw event data",
    path="/mnt/dlt/bronze/events"
)
@dlt.expect("valid_event_id", "event_id IS NOT NULL")
def bronze_events():
    return spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "events") \
        .option("startingOffsets", "latest") \
        .load()

print("Bronze layer defined")

# COMMAND

# MAGIC %md
# MAGIC ## Silver Layer - Cleaned Data

# COMMAND

@dlt.table(
    name="silver_events",
    comment="Cleaned event data",
    path="/mnt/dlt/silver/events"
)
@dlt.expect_or_drop("no_nulls", "event_id IS NOT NULL AND timestamp IS NOT NULL")
def silver_events():
    df = dlt.read("bronze_events")
    return df.dropna()

print("Silver layer defined")

# COMMAND

# MAGIC %md
# MAGIC ## Gold Layer - Aggregations

# COMMAND

@dlt.table(
    name="gold_metrics",
    comment="Aggregated metrics",
    path="/mnt/dlt/gold/metrics"
)
def gold_metrics():
    from pyspark.sql.functions import date_trunc, count, sum as spark_sum, avg
    
    df = dlt.read("silver_events")
    
    return df.groupBy(
        date_trunc("hour", col("timestamp")).alias("hour")
    ).agg(
        count("*").alias("event_count"),
        spark_sum("value").alias("total_value"),
        avg("value").alias("avg_value")
    ).orderBy("hour")

print("Gold layer defined")
