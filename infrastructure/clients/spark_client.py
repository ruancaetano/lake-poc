import os
from typing import Optional
from pyspark.sql import SparkSession

from infrastructure.configs.default_values import MINIO_ACCESS_KEY, MINIO_ENDPOINT, MINIO_SECRET_KEY


class SparkClient:

    def __init__(self, 
                 app_name: str = "Lake-POC-Spark-Job",
                 minio_endpoint: str = MINIO_ENDPOINT,
                 minio_access_key: str = MINIO_ACCESS_KEY,
                 minio_secret_key: str = MINIO_SECRET_KEY,
                 include_kafka: bool = False):

        self.app_name = app_name
        self.minio_endpoint = minio_endpoint
        self.minio_access_key = minio_access_key
        self.minio_secret_key = minio_secret_key
        self.include_kafka = include_kafka
        self._spark_session: Optional[SparkSession] = None
    
    def get_spark_session(self) -> SparkSession:

        if self._spark_session is None:
            self._spark_session = self._create_spark_session()
        
        return self._spark_session
    
    def _create_spark_session(self) -> SparkSession:

        packages = [
            'org.apache.hadoop:hadoop-aws:3.3.4',
            'com.amazonaws:aws-java-sdk-bundle:1.11.1034'
        ]
        
        if self.include_kafka:
            packages.append('org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1')
        
        os.environ['PYSPARK_SUBMIT_ARGS'] = (
            f'--packages {",".join(packages)} pyspark-shell'
        )
        
        # Build Spark session
        builder = SparkSession.builder \
            .appName(self.app_name) \
            .config("spark.driver.host", "0.0.0.0") \
            .config("spark.driver.bindAddress", "0.0.0.0")
        
        # MinIO S3A configurations
        builder = builder \
            .config("spark.hadoop.fs.s3a.access.key", self.minio_access_key) \
            .config("spark.hadoop.fs.s3a.secret.key", self.minio_secret_key) \
            .config("spark.hadoop.fs.s3a.endpoint", self.minio_endpoint) \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
            .config("spark.hadoop.fs.s3a.connection.timeout", "60000") \
            .config("spark.hadoop.fs.s3a.socket.timeout", "60000")
        
        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        
        return spark
    
    def stop(self):

        if self._spark_session is not None:
            self._spark_session.stop()
            self._spark_session = None


# Convenience functions for common configurations
def create_bronze_spark_client(app_name: str = "Bronze-Layer-Kafka-To-MinIO") -> SparkClient:
    return SparkClient(app_name=app_name, include_kafka=True)

def create_silver_spark_client(app_name: str = "Silver-Layer-Bronze-To-Silver") -> SparkClient:
    return SparkClient(app_name=app_name, include_kafka=False)


def create_gold_spark_client(app_name: str = "Gold-Layer-Silver-To-Gold") -> SparkClient:
    return SparkClient(app_name=app_name, include_kafka=False)
