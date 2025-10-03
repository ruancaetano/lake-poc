#!/usr/bin/env python3

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

from infrastructure.configs.default_values import BRONZE_MINIO_BUCKET, SILVER_CHECKPOINT_BASE, SILVER_MINIO_BUCKET
from schemas.bronze_schemas import BRONZE_SCHEMAS
from spark_jobs.silver.customers_bronze_to_silver import process_customers_silver
from spark_jobs.silver.orders_bronze_to_silver import process_orders_silver
from spark_jobs.silver.products_bronze_to_silver import process_products_silver
from infrastructure.clients import create_silver_spark_client

def create_spark_session():
    spark_client = create_silver_spark_client()
    return spark_client.get_spark_session()

def write_to_silver(df, bucket, table_name, checkpoint_path):
    silver_path = f"s3a://{bucket}/{table_name}"
    
    return df.writeStream \
        .format("parquet") \
        .outputMode("append") \
        .option("path", silver_path) \
        .option("checkpointLocation", checkpoint_path) \
        .partitionBy("processed_at") \
        .trigger(processingTime="60 seconds") \
        .start()

def main():
    
    topics_config = {
        "customers": process_customers_silver,
        "products": process_products_silver,
        "orders": process_orders_silver
    }
    
    print("Starting Silver Layer Processing...")
    
    spark = create_spark_session()
    
    streams = []
    
    try:
        for topic_name, process_func in topics_config.items():
            bronze_df = spark.readStream \
                .format("json") \
                .option("path", f"s3a://{BRONZE_MINIO_BUCKET}/{topic_name}") \
                .schema(BRONZE_SCHEMAS[topic_name]) \
                .load()
            
            processed_df = process_func(bronze_df)
            checkpoint_path = f"{SILVER_CHECKPOINT_BASE}/{topic_name}"
            stream = write_to_silver(
                processed_df,
                SILVER_MINIO_BUCKET,
                topic_name,
                checkpoint_path
            )
            
            streams.append(stream)
        
        for stream in streams:
            stream.awaitTermination()
            
    except KeyboardInterrupt:
        print("Interrupted by user")
    except Exception as e:
        print(f"Error: {e}")
        raise
    finally:
        for stream in streams:
            if stream.isActive:
                stream.stop()
        spark.stop()

if __name__ == "__main__":
    main()
