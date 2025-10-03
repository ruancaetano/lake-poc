#!/usr/bin/env python3

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

from schemas.source_schemas import CUSTOMER_SOURCE_SCHEMA


def process_customers_silver(df):
    customers_df = df.select(
        col("kafka_timestamp"),
        col("ingestion_timestamp"),
        from_json(col("raw_data"), CUSTOMER_SOURCE_SCHEMA).alias("data")
    ).select("kafka_timestamp", "ingestion_timestamp", "data.*")
    
    transformed_df = customers_df \
        .filter(col("customer_id").isNotNull()) \
        .filter(col("email").isNotNull()) \
        .withColumn("full_name", concat_ws(" ", col("first_name"), col("last_name"))) \
        .withColumn("birth_date", to_date(col("birth_date"), "yyyy-MM-dd")) \
        .withColumn("registration_date", to_timestamp(col("registration_date"))) \
        .withColumn("age", floor(datediff(current_date(), col("birth_date")) / 365.25)) \
        .withColumn("customer_age_group", 
                   when(col("age") < 25, "18-24")
                   .when(col("age") < 35, "25-34")
                   .when(col("age") < 45, "35-44")
                   .when(col("age") < 55, "45-54")
                   .when(col("age") < 65, "55-64")
                   .otherwise("65+")) \
        .withColumn("email_domain", split(col("email"), "@").getItem(1)) \
        .withColumn("phone_clean", regexp_replace(col("phone"), "[^0-9]", "")) \
        .withColumn("processed_at", current_timestamp()) \
        .withColumn("data_quality_score", 
                   when(col("first_name").isNotNull() & 
                        col("last_name").isNotNull() & 
                        col("email").isNotNull() & 
                        col("phone").isNotNull() & 
                        col("birth_date").isNotNull(), 100)
                   .otherwise(75))
    
    return transformed_df
