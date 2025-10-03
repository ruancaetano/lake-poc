KAFKA_SERVERS = "127.0.0.1:9092"

KAFKA_TOPICS = {
    "customers": "ecommerce.customers",
    "products": "ecommerce.products",
    "orders": "ecommerce.orders"
}


MINIO_ENDPOINT = "http://localhost:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BRONZE_MINIO_BUCKET = "bronze"
SILVER_MINIO_BUCKET = "silver"
GOLD_MINIO_BUCKET = "gold"


BRONZE_CHECKPOINT_BASE = "./data/checkpoints/bronze"
SILVER_CHECKPOINT_BASE = "./data/checkpoints/silver"
GOLD_CHECKPOINT_BASE = "./data/checkpoints/gold"


