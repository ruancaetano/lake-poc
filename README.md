# Data Lakehouse POC - E-commerce Analytics

Complete data lakehouse implementation with Bronze, Silver, and Gold layers using Spark Streaming, MinIO (S3), and Kafka.

## Architecture Overview

```
Kafka Topics          Bronze Layer        Silver Layer        Gold Layer
(Raw Events)       (Raw Storage)      (Clean Data)      (Analytics)
     │                   │                   │                 │
     │                   │                   │                 │
     ▼                   ▼                   ▼                 ▼
┌──────────┐      ┌────────────┐     ┌────────────┐    ┌──────────────┐
│ customers│─────▶│   JSON     │────▶│  Parquet   │───▶│   Parquet    │
│ products │      │ Partitioned│     │ Validated  │    │  Aggregated  │
│ orders   │      │   by date  │     │ Enriched   │    │   Metrics    │
└──────────┘      └────────────┘     └────────────┘    └──────────────┘
                   MinIO (S3)         MinIO (S3)        MinIO (S3)
```

## Layer Responsibilities

### Bronze Layer - Raw Data Ingestion

**Purpose:** Store raw data exactly as received from sources

**Responsibilities:**

- Consume messages from Kafka topics
- Preserve original data format (JSON)
- Add ingestion metadata (timestamp, partition, offset)
- Partition by ingestion date and hour
- No data transformation or validation

**Data Structure:**

```
bronze/
└── {topic}/
    └── ingestion_date={date}/
        └── ingestion_hour={hour}/
            └── *.json
```

## **Technology:** Spark Structured Streaming with Kafka Consumer + MinIO

### Silver Layer - Clean and Validated Data

**Purpose:** Transform raw data into clean, validated, and enriched datasets

**Responsibilities:**

- Parse JSON from Bronze layer
- Validate data quality (null checks, type validation)
- Apply business rules and transformations
- Add calculated fields and enrichments
- Filter invalid records
- Structure data for analytics

**Data Structure:**

```
silver/
└── {table}/
    └── processed_at={timestamp}/
        └── *.parquet
```

**Technology:** Spark Structured Streaming + MinIO

---

### Gold Layer - Business Metrics

**Purpose:** Provide aggregated, business-ready analytics

**Responsibilities:**

- Join data from multiple Silver tables
- Create business KPIs and metrics
- Aggregate at multiple dimensions
- Generate executive summaries
- Optimize for dashboard consumption

**Data Structure:**

```
gold/
├── sales_metrics/
│   └── order_year={year}/
│       └── order_month={month}/
└── daily_sales_summary/
    └── order_year={year}/
        └── order_month={month}/
```

**Technology:** Spark Batch Processing + MinIO

---

## Quick Start

### 1. Start Infrastructure

```bash
# Start storage (MinIO)
docker-compose -f infrastructure/compose/storage/docker-compose.yml up -d

# Start Kafka
docker-compose -f infrastructure/compose/kafka/docker-compose.yml up -d
```

### 2. Initialize Services

Wait for services to be healthy, then run setup scripts:

```bash
# Initialize MinIO buckets
./infrastructure/compose/storage/setup.sh

# Initialize Kafka topics and consumer groups
./infrastructure/compose/kafka/setup.sh
```

### 3. Generate Sample Data

```bash
poetry run python data_generators/main.py
```

### 4. Run Bronze Layer (Kafka → MinIO)

```bash
poetry run python spark_jobs/bronze/source_to_bronze.py
```

### 5. Run Silver Layer (Bronze → Silver)

```bash
poetry run python spark_jobs/silver/bronze_to_silver.py
```

### 6. Run Gold Layer (Silver → Gold)

```bash
poetry run python spark_jobs/gold/sales_metrics.py
```

## Project Structure

```
lake-poc/
├── data/                           # Data storage (MinIO mount)
│   ├── bronze/                     # Raw data from Kafka
│   ├── silver/                     # Clean, validated data
│   └── gold/                       # Business metrics
│
├── spark_jobs/                     # Processing jobs
│   ├── bronze/
│   │   └── kafka_to_spark_minio.py      # Bronze ingestion
│   ├── silver/
│   │   ├── bronze_to_silver.py          # Silver orchestrator
│   │   ├── customers_bronze_to_silver.py
│   │   ├── orders_bronze_to_silver.py
│   │   └── products_bronze_to_silver.py
│   └── gold/
│       └── sales_metrics.py             # Gold metrics
│
├── schemas/                        # Data schemas
│   ├── bronze_schemas.py           # Bronze data structure
│   ├── source_schemas.py           # Source system schemas
│   └── silver_schemas.py           # Silver layer schemas
│
├── infrastructure/                 # Infrastructure code
│   ├── clients/                    # Reusable clients
│   │   ├── spark_client.py         # Spark session management
│   │   ├── minio_client.py         # MinIO operations
│   │   └── kafka_*_client.py       # Kafka producers/consumers
│   └── compose/                    # Docker compose files
│
├── data_generators/                # Sample data generation
│   └── ecommerce/                  # E-commerce generators
│
├── dashboard/                      # Visualization
│   └── sales_dashboard.py          # Streamlit dashboard
│
└── pyproject.toml                  # Dependencies
``
```
