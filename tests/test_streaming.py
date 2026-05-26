"""Tests for streaming operations"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from src.transformations.stream_transformers import StreamTransformers


@pytest.fixture(scope="session")
def spark():
    """Create Spark session for testing"""
    return SparkSession.builder \
        .appName("test") \
        .master("local") \
        .config("spark.sql.shuffle.partitions", "1") \
        .getOrCreate()


class TestStreamTransformers:
    """Tests for streaming transformers"""
    
    def test_add_watermark(self, spark):
        """Test watermark addition"""
        data = [(1, "event1"), (2, "event2")]
        df = spark.createDataFrame(data, ["id", "event"])
        
        # Add timestamp column
        from pyspark.sql.functions import current_timestamp
        df_with_ts = df.withColumn("timestamp", current_timestamp())
        
        # This should not raise an exception
        result = StreamTransformers.add_watermark(df_with_ts, "timestamp", "10 minutes")
        assert result is not None
    
    def test_add_processing_metadata(self, spark):
        """Test metadata addition"""
        data = [(1, "event1"), (2, "event2")]
        df = spark.createDataFrame(data, ["id", "event"])
        
        result = StreamTransformers.add_processing_metadata(df)
        assert "processing_time" in result.columns
        assert result.count() == 2
