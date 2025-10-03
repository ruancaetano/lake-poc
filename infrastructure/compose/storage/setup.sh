#!/bin/bash

set -e

echo "Initializing MinIO buckets..."

docker exec lake-minio mkdir -p /data/bronze
docker exec lake-minio mkdir -p /data/silver
docker exec lake-minio mkdir -p /data/gold

echo "Buckets created successfully"
docker exec lake-minio ls -la /data

