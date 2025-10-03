from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

from infrastructure.clients import create_bronze_spark_client
from infrastructure.configs.default_values import BRONZE_CHECKPOINT_BASE, BRONZE_MINIO_BUCKET, KAFKA_SERVERS

def create_spark_session():
    spark_client = create_bronze_spark_client()
    return spark_client.get_spark_session()

def get_kafka_stream(spark, topic, kafka_servers):
    
    return spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_servers) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", "1000") \
        .load()

def process_kafka_message(df, topic):
    
    processed_df = df.select(
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_data")
    ).withColumn("ingestion_timestamp", current_timestamp()) \
     .withColumn("ingestion_date", current_date()) \
     .withColumn("ingestion_hour", hour(current_timestamp())) \
     .withColumn("source_topic", lit(topic))
    
    return processed_df

def write_to_minio_parquet(df, bucket, topic_name, checkpoint_path):
    
    s3_path = f"s3a://{bucket}/{topic_name}"
    
    return df.writeStream \
        .format("json") \
        .outputMode("append") \
        .option("path", s3_path) \
        .option("checkpointLocation", checkpoint_path) \
        .partitionBy("ingestion_date", "ingestion_hour") \
        .trigger(processingTime="30 seconds") \
        .start()


def main():
    topics = ["ecommerce.customers", "ecommerce.products", "ecommerce.orders"]
    spark = create_spark_session()
    
    streams = []
    
    try:
        # Create stream for each topic
        for topic in topics:
            print(f"Configurating stream for topic: {topic}")
            
            topic_name = topic.replace("ecommerce.", "")
            checkpoint_path = f"{BRONZE_CHECKPOINT_BASE}/{topic_name}"
            
            kafka_stream = get_kafka_stream(spark, topic, KAFKA_SERVERS)
            processed_stream = process_kafka_message(kafka_stream, topic)
            
            stream = write_to_minio_parquet(
                processed_stream, 
                BRONZE_MINIO_BUCKET, 
                topic_name, 
                checkpoint_path
            )
            streams.append(stream)
            
            print(f"Stream started for {topic}")
        
        print(f"{len(streams)} streams active. Waiting for data...")
        
        for stream in streams:
            stream.awaitTermination()
            
    except KeyboardInterrupt:
        print("Interrupted by user")
    except Exception as e:
        print(f"Error: {e}")
        import traceback
        traceback.print_exc()
        raise
    finally:
        # Stop streams gracefully
        for stream in streams:
            if stream.isActive:
                stream.stop()
        
        spark.stop()
        print("Bronze Layer Ingestion stopped")

if __name__ == "__main__":
    main()