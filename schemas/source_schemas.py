#!/usr/bin/env python3

from pyspark.sql.types import *

CUSTOMER_SOURCE_SCHEMA = StructType([
    StructField("customer_id", StringType(), True),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("birth_date", StringType(), True),
    StructField("gender", StringType(), True),
    StructField("registration_date", StringType(), True),
    StructField("address", StructType([
        StructField("street", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("zip_code", StringType(), True),
        StructField("country", StringType(), True)
    ]), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True)
])

PRODUCT_SOURCE_SCHEMA = StructType([
    StructField("product_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("description", StringType(), True),
    StructField("category", StringType(), True),
    StructField("subcategory", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("cost", DoubleType(), True),
    StructField("weight", DoubleType(), True),
    StructField("dimensions", StringType(), True),
    StructField("color", StringType(), True),
    StructField("created_date", StringType(), True),
    StructField("status", StringType(), True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True)
])

ORDER_ITEM_SOURCE_SCHEMA = StructType([
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("discount", DoubleType(), True),
    StructField("total", DoubleType(), True)
])

SHIPPING_ADDRESS_SOURCE_SCHEMA = StructType([
    StructField("street", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("zip_code", StringType(), True),
    StructField("country", StringType(), True)
])

ORDER_SOURCE_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("status", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("payment_status", StringType(), True),
    StructField("shipping_method", StringType(), True),
    StructField("shipping_cost", DoubleType(), True),
    StructField("discount_amount", DoubleType(), True),
    StructField("tax_amount", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("items", ArrayType(ORDER_ITEM_SOURCE_SCHEMA), True),
    StructField("shipping_address", SHIPPING_ADDRESS_SOURCE_SCHEMA, True),
    StructField("created_at", StringType(), True),
    StructField("updated_at", StringType(), True)
])
