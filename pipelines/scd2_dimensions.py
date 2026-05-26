"""SCD Type 2 Dimension Pipeline"""

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, current_timestamp, when, row_number
from pyspark.sql.window import Window
from src.transformations.dimension_handlers import DimensionHandler
from src.config.config import get_config
from src.logging.logger import setup_logger

logger = setup_logger(__name__)


def setup_scd2_customer_dimension(spark: SparkSession, environment: str = "dev"):
    """Setup SCD Type 2 customer dimension table
    
    Args:
        spark: SparkSession
        environment: Environment (dev, staging, prod)
    """
    config = get_config(environment)
    target_schema = config.get_nested("pipelines.target_schema", "default")
    
    logger.info(f"Setting up SCD2 customer dimension in {target_schema}")
    
    # Create table
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target_schema}.dim_customer (
            customer_id STRING,
            customer_name STRING,
            email STRING,
            phone STRING,
            address STRING,
            effective_date TIMESTAMP,
            end_date TIMESTAMP,
            is_current BOOLEAN
        )
        USING DELTA
        PARTITIONED BY (is_current)
    """)
    
    logger.info(f"SCD2 customer dimension table created in {target_schema}")


def merge_customer_updates(spark: SparkSession, customer_updates: DataFrame, environment: str = "dev"):
    """Merge customer updates using SCD Type 2
    
    Args:
        spark: SparkSession
        customer_updates: DataFrame with customer updates
        environment: Environment (dev, staging, prod)
    """
    config = get_config(environment)
    target_schema = config.get_nested("pipelines.target_schema", "default")
    target_table = f"{target_schema}.dim_customer"
    
    logger.info(f"Merging customer updates into {target_table}")
    
    # Add metadata
    updates_with_meta = customer_updates.select(
        "*",
        current_timestamp().alias("effective_date")
    )
    
    updates_with_meta.createOrReplaceTempView("customer_updates")
    
    # Merge for SCD Type 2
    merge_sql = f"""
        MERGE INTO {target_table} t
        USING customer_updates s
        ON t.customer_id = s.customer_id
        WHEN MATCHED AND (
            t.customer_name != s.customer_name OR
            t.email != s.email OR
            t.phone != s.phone OR
            t.address != s.address
        ) THEN
            UPDATE SET t.end_date = current_timestamp() - INTERVAL 1 DAY, t.is_current = false
        WHEN NOT MATCHED THEN
            INSERT (customer_id, customer_name, email, phone, address, effective_date, end_date, is_current)
            VALUES (s.customer_id, s.customer_name, s.email, s.phone, s.address, s.effective_date, NULL, true)
    """
    
    spark.sql(merge_sql)
    logger.info(f"Customer updates merged successfully")


def get_customer_history(spark: SparkSession, customer_id: str, environment: str = "dev") -> DataFrame:
    """Get complete history of a customer
    
    Args:
        spark: SparkSession
        customer_id: Customer ID
        environment: Environment (dev, staging, prod)
        
    Returns:
        DataFrame with customer history
    """
    config = get_config(environment)
    target_schema = config.get_nested("pipelines.target_schema", "default")
    target_table = f"{target_schema}.dim_customer"
    
    logger.info(f"Getting history for customer {customer_id}")
    
    return spark.sql(
        f"SELECT * FROM {target_table} WHERE customer_id = '{customer_id}' ORDER BY effective_date"
    )


def get_current_customers(spark: SparkSession, environment: str = "dev") -> DataFrame:
    """Get current customer records
    
    Args:
        spark: SparkSession
        environment: Environment (dev, staging, prod)
        
    Returns:
        DataFrame with current customer records
    """
    config = get_config(environment)
    target_schema = config.get_nested("pipelines.target_schema", "default")
    target_table = f"{target_schema}.dim_customer"
    
    logger.info(f"Getting current customers from {target_table}")
    
    return spark.sql(f"SELECT * FROM {target_table} WHERE is_current = true")
