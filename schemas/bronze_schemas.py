from pyspark.sql.types import *

BRONZE_BASE_SCHEMA = StructType([
    StructField("topic", StringType(), True),
    StructField("partition", IntegerType(), True),
    StructField("offset", LongType(), True),
    StructField("kafka_timestamp", StringType(), True),
    StructField("kafka_key", StringType(), True),
    StructField("raw_data", StringType(), True),
    StructField("ingestion_timestamp", StringType(), True),
    StructField("source_topic", StringType(), True)
])

BRONZE_SCHEMAS = {
    "customers": BRONZE_BASE_SCHEMA,
    "products": BRONZE_BASE_SCHEMA,
    "orders": BRONZE_BASE_SCHEMA
}
