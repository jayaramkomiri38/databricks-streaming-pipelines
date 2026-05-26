"""Delta Live Tables Pipeline Definition"""

import dlt
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_timestamp, when
import logging

logger = logging.getLogger(__name__)


# Bronze Layer - Raw data ingestion
@dlt.table(
    name="bronze_events",
    comment="Raw event data from Kafka",
    path="/mnt/dlt/bronze/events"
)
@dlt.expect("valid_event_id", "event_id IS NOT NULL")
@dlt.expect_or_drop("valid_timestamp", "timestamp IS NOT NULL")
def bronze_events():
    """Ingest raw event data"""
    return spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "events") \
        .option("startingOffsets", "latest") \
        .load() \
        .select(
            col("key").cast("string"),
            col("value").cast("string"),
            col("timestamp")
        )


# Silver Layer - Cleaned and validated data
@dlt.table(
    name="silver_events",
    comment="Cleaned and validated event data",
    path="/mnt/dlt/silver/events"
)
@dlt.expect_or_drop("valid_event_type", "event_type IN ('click', 'view', 'purchase')")
@dlt.expect("no_negative_values", "amount >= 0")
def silver_events():
    """Clean and validate event data"""
    from pyspark.sql.functions import from_json, schema_of_json
    
    df_bronze = dlt.read("bronze_events")
    
    schema = """event_id STRING, event_type STRING, user_id STRING, amount DOUBLE, timestamp TIMESTAMP"""
    
    return df_bronze \
        .select(
            from_json(col("value"), schema).alias("parsed")
        ) \
        .select("parsed.*") \
        .dropna() \
        .withColumn("processed_at", current_timestamp())


# Gold Layer - Business metrics and aggregations
@dlt.table(
    name="gold_daily_metrics",
    comment="Daily aggregated metrics",
    path="/mnt/dlt/gold/daily_metrics"
)
def gold_daily_metrics():
    """Create daily aggregated metrics"""
    from pyspark.sql.functions import date_trunc, sum as spark_sum, count, avg
    
    df_silver = dlt.read("silver_events")
    
    return df_silver \
        .groupBy(
            date_trunc("day", col("timestamp")).alias("date"),
            col("event_type")
        ) \
        .agg(
            count("*").alias("event_count"),
            spark_sum("amount").alias("total_amount"),
            avg("amount").alias("avg_amount")
        ) \
        .orderBy("date", "event_type")


@dlt.table(
    name="gold_user_metrics",
    comment="User-level aggregated metrics",
    path="/mnt/dlt/gold/user_metrics"
)
def gold_user_metrics():
    """Create user-level aggregated metrics"""
    from pyspark.sql.functions import sum as spark_sum, count, avg, max as spark_max
    
    df_silver = dlt.read("silver_events")
    
    return df_silver \
        .groupBy("user_id") \
        .agg(
            count("*").alias("total_events"),
            spark_sum("amount").alias("total_spent"),
            avg("amount").alias("avg_spend"),
            spark_max("timestamp").alias("last_activity")
        ) \
        .orderBy(col("total_spent").desc())


# Data quality expectations
@dlt.expectation(name="valid_amounts")
def valid_amounts():
    return dlt.read("silver_events").filter("amount >= 0")
