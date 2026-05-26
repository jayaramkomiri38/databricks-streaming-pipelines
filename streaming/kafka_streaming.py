"""Kafka Streaming Job"""

import logging
import sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
from src.utils.spark_utils import SparkHelper
from src.utils.checkpoint_utils import CheckpointManager
from src.transformations.stream_transformers import StreamTransformers
from src.config.config import get_config
from src.logging.logger import setup_logger

logger = setup_logger(__name__)


def run_kafka_streaming(environment: str = "dev"):
    """Execute Kafka streaming job
    
    Args:
        environment: Environment to run in (dev, staging, prod)
    """
    
    config = get_config(environment)
    spark = SparkHelper.get_or_create_spark_session("KafkaStreaming")
    
    logger.info(f"Starting Kafka Streaming job in {environment} environment")
    
    try:
        # Configuration
        brokers = config.get_nested("streaming.kafka.brokers")
        topic = config.get_nested("streaming.kafka.topic")
        checkpoint_path = config.get_nested("streaming.checkpoint_path")
        output_path = config.get_nested("streaming.output_path")
        processing_time = config.get_nested("streaming.processing_time", "30 seconds")
        watermark = config.get_nested("streaming.watermark", "10 minutes")
        
        # Create checkpoint directory
        CheckpointManager.create_checkpoint_path(checkpoint_path)
        
        # Read from Kafka
        logger.info(f"Reading from Kafka topic: {topic}")
        df_kafka = SparkHelper.read_kafka(spark, brokers, topic)
        
        # Define schema for JSON message
        schema = StructType([
            StructField("event_id", StringType()),
            StructField("timestamp", TimestampType()),
            StructField("event_type", StringType()),
            StructField("value", DoubleType()),
            StructField("user_id", StringType())
        ])
        
        # Parse JSON
        df_parsed = StreamTransformers.parse_json_message(df_kafka, schema)
        
        # Add watermark
        df_watermarked = StreamTransformers.add_watermark(df_parsed, "timestamp", watermark)
        
        # Add processing metadata
        df_processed = StreamTransformers.add_processing_metadata(df_watermarked)
        
        # Write stream
        logger.info(f"Writing stream to {output_path}")
        SparkHelper.write_stream(
            df_processed,
            checkpoint_path=checkpoint_path,
            output_path=output_path,
            format="delta",
            mode="append",
            processing_time=processing_time,
            name="kafka_streaming_job"
        )
        
        logger.info("Kafka Streaming job completed")
        return True
        
    except Exception as e:
        logger.error(f"Kafka Streaming job failed: {str(e)}", exc_info=True)
        return False
    
    finally:
        spark.stop()


if __name__ == "__main__":
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    success = run_kafka_streaming(environment)
    sys.exit(0 if success else 1)
