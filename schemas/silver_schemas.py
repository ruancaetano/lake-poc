#!/usr/bin/env python3

from pyspark.sql.types import *

CUSTOMER_SILVER_SCHEMA = StructType([
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("ingestion_timestamp", TimestampType(), True),
    StructField("customer_id", StringType(), False),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("full_name", StringType(), True),
    StructField("email", StringType(), False),
    StructField("email_domain", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("phone_clean", StringType(), True),
    StructField("birth_date", DateType(), True),
    StructField("age", IntegerType(), True),
    StructField("customer_age_group", StringType(), True),
    StructField("gender", StringType(), True),
    StructField("registration_date", TimestampType(), True),
    StructField("address", StructType([
        StructField("street", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("zip_code", StringType(), True),
        StructField("country", StringType(), True)
    ]), True),
    StructField("processed_at", TimestampType(), True),
    StructField("data_quality_score", IntegerType(), True)
])

PRODUCT_SILVER_SCHEMA = StructType([
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("ingestion_timestamp", TimestampType(), True),
    StructField("product_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("name_length", IntegerType(), True),
    StructField("description", StringType(), True),
    StructField("description_length", IntegerType(), True),
    StructField("category", StringType(), True),
    StructField("subcategory", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("cost", DoubleType(), True),
    StructField("profit_margin", DoubleType(), True),
    StructField("price_category", StringType(), True),
    StructField("weight", DoubleType(), True),
    StructField("dimensions", StringType(), True),
    StructField("color", StringType(), True),
    StructField("created_date", DateType(), True),
    StructField("status", StringType(), True),
    StructField("is_active", BooleanType(), True),
    StructField("processed_at", TimestampType(), True),
    StructField("data_quality_score", IntegerType(), True)
])

ORDER_SILVER_SCHEMA = StructType([
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("ingestion_timestamp", TimestampType(), True),
    StructField("order_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("order_date", TimestampType(), True),
    StructField("order_year", IntegerType(), True),
    StructField("order_month", IntegerType(), True),
    StructField("order_day_of_week", IntegerType(), True),
    StructField("order_hour", IntegerType(), True),
    StructField("is_weekend", BooleanType(), True),
    StructField("status", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("payment_status", StringType(), True),
    StructField("shipping_method", StringType(), True),
    StructField("shipping_cost", DoubleType(), True),
    StructField("discount_amount", DoubleType(), True),
    StructField("discount_percentage", DoubleType(), True),
    StructField("tax_amount", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("subtotal", DoubleType(), True),
    StructField("order_value_category", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("items", ArrayType(StructType([
        StructField("product_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("discount", DoubleType(), True),
        StructField("total", DoubleType(), True)
    ])), True),
    StructField("items_count", IntegerType(), True),
    StructField("shipping_address", StructType([
        StructField("street", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("zip_code", StringType(), True),
        StructField("country", StringType(), True)
    ]), True),
    StructField("processed_at", TimestampType(), True),
    StructField("data_quality_score", IntegerType(), True)
])

SILVER_SCHEMAS = {
    "customers": CUSTOMER_SILVER_SCHEMA,
    "products": PRODUCT_SILVER_SCHEMA,
    "orders": ORDER_SILVER_SCHEMA
}
