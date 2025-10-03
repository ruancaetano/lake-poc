#!/usr/bin/env python3

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

from schemas.source_schemas import ORDER_SOURCE_SCHEMA

def process_orders_silver(df):
    orders_df = df.select(
        col("kafka_timestamp"),
        col("ingestion_timestamp"),
        from_json(col("raw_data"), ORDER_SOURCE_SCHEMA).alias("data")
    ).select("kafka_timestamp", "ingestion_timestamp", "data.*")
    
    transformed_df = orders_df \
        .filter(col("order_id").isNotNull()) \
        .filter(col("customer_id").isNotNull()) \
        .filter(col("total_amount") > 0) \
        .withColumn("order_date", to_timestamp(col("order_date"))) \
        .withColumn("order_year", year(col("order_date"))) \
        .withColumn("order_month", month(col("order_date"))) \
        .withColumn("order_day_of_week", dayofweek(col("order_date"))) \
        .withColumn("order_hour", hour(col("order_date"))) \
        .withColumn("items_count", size(col("items"))) \
        .withColumn("subtotal", col("total_amount") - col("shipping_cost") - col("tax_amount") + col("discount_amount")) \
        .withColumn("discount_percentage", 
                   when(col("subtotal") > 0, round(col("discount_amount") / col("subtotal") * 100, 2))
                   .otherwise(0)) \
        .withColumn("order_value_category", 
                   when(col("total_amount") < 100, "Low")
                   .when(col("total_amount") < 500, "Medium")
                   .when(col("total_amount") < 1000, "High")
                   .otherwise("Very High")) \
        .withColumn("is_weekend", col("order_day_of_week").isin([1, 7])) \
        .withColumn("processed_at", current_timestamp()) \
        .withColumn("data_quality_score", 
                   when(col("order_id").isNotNull() & 
                        col("customer_id").isNotNull() & 
                        col("total_amount").isNotNull() & 
                        (col("items_count") > 0), 100)
                   .otherwise(75))
    
    return transformed_df