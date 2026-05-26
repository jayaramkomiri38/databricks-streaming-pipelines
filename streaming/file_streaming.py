"""File Streaming Job"""

import logging
import sys
from pyspark.sql import SparkSession
from src.utils.spark_utils import SparkHelper
from src.utils.checkpoint_utils import CheckpointManager
from src.transformations.stream_transformers import StreamTransformers
from src.config.config import get_config
from src.logging.logger import setup_logger

logger = setup_logger(__name__)


def run_file_streaming(environment: str = "dev", input_path: str = None):
    """Execute file streaming job
    
    Args:
        environment: Environment to run in (dev, staging, prod)
        input_path: Path to input files
    """
    
    config = get_config(environment)
    spark = SparkHelper.get_or_create_spark_session("FileStreaming")
    
    logger.info(f"Starting File Streaming job in {environment} environment")
    
    try:
        # Configuration
        input_path = input_path or config.get_nested("streaming.input_path", "/mnt/data/incoming")
        checkpoint_path = config.get_nested("streaming.checkpoint_path")
        output_path = config.get_nested("streaming.output_path")
        processing_time = config.get_nested("streaming.processing_time", "30 seconds")
        
        # Create checkpoint directory
        CheckpointManager.create_checkpoint_path(checkpoint_path)
        
        # Read from file
        logger.info(f"Reading files from {input_path}")
        df_file = spark.readStream \
            .schema("id INT, name STRING, value DOUBLE, timestamp TIMESTAMP") \
            .csv(input_path)
        
        # Add processing metadata
        df_processed = StreamTransformers.add_processing_metadata(df_file)
        
        # Write stream
        logger.info(f"Writing stream to {output_path}")
        SparkHelper.write_stream(
            df_processed,
            checkpoint_path=checkpoint_path,
            output_path=output_path,
            format="delta",
            mode="append",
            processing_time=processing_time,
            name="file_streaming_job"
        )
        
        logger.info("File Streaming job completed")
        return True
        
    except Exception as e:
        logger.error(f"File Streaming job failed: {str(e)}", exc_info=True)
        return False
    
    finally:
        spark.stop()


if __name__ == "__main__":
    environment = sys.argv[1] if len(sys.argv) > 1 else "dev"
    input_path = sys.argv[2] if len(sys.argv) > 2 else None
    success = run_file_streaming(environment, input_path)
    sys.exit(0 if success else 1)
