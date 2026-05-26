"""Spark utilities for streaming"""

from pyspark.sql import SparkSession, DataFrame
from typing import Optional, Dict, Any
import logging

logger = logging.getLogger(__name__)


class SparkHelper:
    """Helper class for Spark streaming operations"""
    
    @staticmethod
    def get_or_create_spark_session(app_name: str, config: Optional[Dict] = None) -> SparkSession:
        """Create or get Spark session
        
        Args:
            app_name: Name of the Spark application
            config: Optional dictionary of Spark configurations
            
        Returns:
            SparkSession instance
        """
        builder = SparkSession.builder.appName(app_name)
        
        if config:
            for key, value in config.items():
                builder = builder.config(key, value)
        
        return builder.getOrCreate()
    
    @staticmethod
    def read_kafka(spark: SparkSession, brokers: str, topic: str, **options) -> DataFrame:
        """Read from Kafka
        
        Args:
            spark: SparkSession instance
            brokers: Kafka brokers (comma-separated)
            topic: Kafka topic
            **options: Additional Kafka options
            
        Returns:
            DataFrame
        """
        logger.info(f"Reading from Kafka topic: {topic}")
        return spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", brokers) \
            .option("subscribe", topic) \
            .option("startingOffsets", "latest") \
            .options(**options) \
            .load()
    
    @staticmethod
    def write_stream(
        df: DataFrame,
        checkpoint_path: str,
        output_path: str,
        format: str = "delta",
        mode: str = "append",
        processing_time: str = "30 seconds",
        name: str = None
    ) -> None:
        """Write streaming DataFrame
        
        Args:
            df: Streaming DataFrame
            checkpoint_path: Path for checkpoint directory
            output_path: Output path
            format: Format to write (delta, parquet, csv)
            mode: Write mode (append, complete, update)
            processing_time: Trigger interval
            name: Query name
        """
        logger.info(f"Writing stream to {output_path}")
        
        query = df.writeStream \
            .format(format) \
            .mode(mode) \
            .option("checkpointLocation", checkpoint_path) \
            .option("path", output_path)
        
        if name:
            query = query.queryName(name)
        
        query.trigger(processingTime=processing_time) \
            .start() \
            .awaitTermination()
    
    @staticmethod
    def write_stream_foreachbatch(
        df: DataFrame,
        foreach_batch_func,
        checkpoint_path: str,
        processing_time: str = "30 seconds",
        name: str = None
    ) -> None:
        """Write streaming DataFrame with foreach batch
        
        Args:
            df: Streaming DataFrame
            foreach_batch_func: Function to apply per batch
            checkpoint_path: Path for checkpoint directory
            processing_time: Trigger interval
            name: Query name
        """
        logger.info("Writing stream with foreachBatch")
        
        query = df.writeStream \
            .foreachBatch(foreach_batch_func) \
            .option("checkpointLocation", checkpoint_path)
        
        if name:
            query = query.queryName(name)
        
        query.trigger(processingTime=processing_time) \
            .start() \
            .awaitTermination()
