"""Stream data transformers"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, from_json, schema_of_json, cast, when, 
    window, lag, current_timestamp
)
from pyspark.sql.types import StructType
import logging

logger = logging.getLogger(__name__)


class StreamTransformers:
    """Transformers for streaming data"""
    
    @staticmethod
    def parse_json_message(df: DataFrame, schema: StructType, key_col: str = "key", value_col: str = "value") -> DataFrame:
        """Parse JSON from Kafka messages
        
        Args:
            df: Input streaming DataFrame
            schema: Schema of the JSON message
            key_col: Column name for key (default: 'key')
            value_col: Column name for value (default: 'value')
            
        Returns:
            DataFrame with parsed JSON
        """
        logger.info("Parsing JSON messages")
        
        parsed = df.select(
            col(key_col).cast("string").alias("key"),
            from_json(col(value_col).cast("string"), schema).alias("value")
        )
        
        return parsed.select("key", "value.*")
    
    @staticmethod
    def add_watermark(df: DataFrame, timestamp_col: str, delay: str = "10 minutes") -> DataFrame:
        """Add watermark to DataFrame
        
        Args:
            df: Input streaming DataFrame
            timestamp_col: Timestamp column name
            delay: Allowable lateness
            
        Returns:
            DataFrame with watermark
        """
        logger.info(f"Adding watermark with delay: {delay}")
        return df.withWatermark(timestamp_col, delay)
    
    @staticmethod
    def aggregate_by_window(
        df: DataFrame,
        timestamp_col: str,
        window_duration: str,
        slide_duration: str = None,
        group_cols: list = None
    ) -> DataFrame:
        """Aggregate data using windows
        
        Args:
            df: Input streaming DataFrame
            timestamp_col: Timestamp column
            window_duration: Window duration
            slide_duration: Slide duration (tumbling if None)
            group_cols: Columns to group by
            
        Returns:
            DataFrame with windowed aggregation
        """
        from pyspark.sql.functions import count, avg, sum as spark_sum, max as spark_max
        
        logger.info(f"Aggregating with window duration: {window_duration}")
        
        if slide_duration:
            window_expr = window(col(timestamp_col), window_duration, slide_duration)
        else:
            window_expr = window(col(timestamp_col), window_duration)
        
        if group_cols:
            return df.groupBy(window_expr, *group_cols).agg(
                count("*").alias("event_count"),
                avg("value").alias("avg_value")
            )
        else:
            return df.groupBy(window_expr).agg(
                count("*").alias("event_count"),
                avg("value").alias("avg_value")
            )
    
    @staticmethod
    def add_processing_metadata(df: DataFrame) -> DataFrame:
        """Add processing timestamp and metadata
        
        Args:
            df: Input streaming DataFrame
            
        Returns:
            DataFrame with metadata columns
        """
        logger.info("Adding processing metadata")
        return df.withColumn("processing_time", current_timestamp())
