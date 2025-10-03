#!/usr/bin/env python3

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

from schemas.source_schemas import PRODUCT_SOURCE_SCHEMA

def process_products_silver(df):
    products_df = df.select(
        col("kafka_timestamp"),
        col("ingestion_timestamp"),
        from_json(col("raw_data"), PRODUCT_SOURCE_SCHEMA).alias("data")
    ).select("kafka_timestamp", "ingestion_timestamp", "data.*")
    
    transformed_df = products_df \
        .filter(col("product_id").isNotNull()) \
        .filter(col("price") > 0) \
        .withColumn("profit_margin", round((col("price") - col("cost")) / col("price") * 100, 2)) \
        .withColumn("price_category", 
                   when(col("price") < 50, "Budget")
                   .when(col("price") < 200, "Mid-Range")
                   .when(col("price") < 500, "Premium")
                   .otherwise("Luxury")) \
        .withColumn("created_date", to_date(col("created_date"))) \
        .withColumn("is_active", col("status") == "active") \
        .withColumn("name_length", length(col("name"))) \
        .withColumn("description_length", length(col("description"))) \
        .withColumn("processed_at", current_timestamp()) \
        .withColumn("data_quality_score", 
                   when(col("name").isNotNull() & 
                        col("category").isNotNull() & 
                        col("price").isNotNull() & 
                        col("cost").isNotNull(), 100)
                   .otherwise(75))
    
    return transformed_df
