"""Tests for pipelines"""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Create Spark session for testing"""
    return SparkSession.builder \
        .appName("test") \
        .master("local") \
        .config("spark.sql.shuffle.partitions", "1") \
        .enableHiveSupport() \
        .getOrCreate()


class TestDLTPipelines:
    """Tests for DLT pipelines"""
    
    def test_spark_session(self, spark):
        """Test Spark session creation"""
        assert spark is not None
        assert spark.sparkContext.appName == "test"
    
    def test_dataframe_creation(self, spark):
        """Test DataFrame creation"""
        data = [(1, "Alice"), (2, "Bob")]
        df = spark.createDataFrame(data, ["id", "name"])
        
        assert df.count() == 2
        assert len(df.columns) == 2
