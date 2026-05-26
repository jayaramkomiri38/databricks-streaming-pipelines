"""Dimension handlers for SCD Type 2"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, when, row_number, rank
)
from pyspark.sql.window import Window
from datetime import datetime
import logging

logger = logging.getLogger(__name__)


class DimensionHandler:
    """Handle Slowly Changing Dimensions (SCD) Type 2"""
    
    @staticmethod
    def merge_scd2(
        spark: SparkSession,
        target_table: str,
        source_df: DataFrame,
        natural_key: list,
        change_cols: list
    ) -> None:
        """Merge source data into SCD Type 2 dimension table
        
        Args:
            spark: SparkSession
            target_table: Target dimension table name
            source_df: Source DataFrame with new/updated records
            natural_key: List of natural key columns
            change_cols: Columns to track changes
        """
        logger.info(f"Merging into SCD2 table: {target_table}")
        
        # Add metadata columns to source
        source_with_meta = source_df.select(
            "*",
            current_timestamp().alias("effective_date")
        )
        
        # Create temporary view
        source_with_meta.createOrReplaceTempView("source_data")
        
        # Merge SQL for SCD Type 2
        natural_key_condition = " AND ".join([f"t.{col} = s.{col}" for col in natural_key])
        change_condition = " OR ".join([f"t.{col} != s.{col}" for col in change_cols])
        
        merge_sql = f"""
            MERGE INTO {target_table} t
            USING source_data s
            ON {natural_key_condition}
            WHEN MATCHED AND ({change_condition}) THEN
                UPDATE SET t.end_date = current_timestamp() - INTERVAL 1 DAY, t.is_current = false
            WHEN NOT MATCHED THEN
                INSERT (*) VALUES (s.*, current_timestamp(), NULL, true)
        """
        
        spark.sql(merge_sql)
        logger.info(f"SCD2 merge completed for {target_table}")
    
    @staticmethod
    def create_scd2_table(spark: SparkSession, table_name: str, schema_df: DataFrame) -> None:
        """Create SCD Type 2 dimension table
        
        Args:
            spark: SparkSession
            table_name: Table name
            schema_df: DataFrame with source schema
        """
        logger.info(f"Creating SCD2 table: {table_name}")
        
        # Get source columns
        source_cols = ",\n            ".join([f"{col} {schema_df.schema[col].dataType.simpleString()}" 
                                 for col in schema_df.columns])
        
        create_sql = f"""
            CREATE TABLE IF NOT EXISTS {table_name} (
                {source_cols},
                effective_date TIMESTAMP,
                end_date TIMESTAMP,
                is_current BOOLEAN
            )
            USING DELTA
            PARTITIONED BY (is_current)
        """
        
        spark.sql(create_sql)
        logger.info(f"SCD2 table created: {table_name}")
    
    @staticmethod
    def get_current_records(spark: SparkSession, table_name: str) -> DataFrame:
        """Get current records from SCD2 table
        
        Args:
            spark: SparkSession
            table_name: Table name
            
        Returns:
            DataFrame with current records only
        """
        logger.info(f"Getting current records from {table_name}")
        return spark.sql(f"SELECT * FROM {table_name} WHERE is_current = true")
    
    @staticmethod
    def get_history(spark: SparkSession, table_name: str, natural_key_values: dict) -> DataFrame:
        """Get complete history for a record
        
        Args:
            spark: SparkSession
            table_name: Table name
            natural_key_values: Dictionary of natural key column-value pairs
            
        Returns:
            DataFrame with complete history
        """
        logger.info(f"Getting history for {natural_key_values}")
        
        where_clause = " AND ".join([f"{col} = '{val}'" for col, val in natural_key_values.items()])
        
        return spark.sql(
            f"SELECT * FROM {table_name} WHERE {where_clause} ORDER BY effective_date"
        )
