from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
from infrastructure.clients import create_gold_spark_client

def create_spark_session():
    spark_client = create_gold_spark_client()
    return spark_client.get_spark_session()

def create_sales_metrics_view(spark):
    customers_df = spark.read.parquet("s3a://silver/customers")
    orders_df = spark.read.parquet("s3a://silver/orders")
    products_df = spark.read.parquet("s3a://silver/products")
    
    orders_items_df = orders_df.select(
        col("order_id"),
        col("customer_id"),
        col("order_date"),
        col("order_year"),
        col("order_month"),
        col("order_day_of_week"),
        col("order_hour"),
        col("total_amount"),
        col("order_value_category"),
        col("is_weekend"),
        col("payment_method"),
        col("status"),
        explode(col("items")).alias("item")
    ).select(
        "*",
        col("item.product_id").alias("product_id"),
        col("item.quantity").alias("quantity"),
        col("item.unit_price").alias("unit_price"),
        col("item.total").alias("item_total")
    ).drop("item")
    
    # Join with customers and products data
    sales_enriched_df = orders_items_df \
        .join(customers_df.select(
            col("customer_id"),
            col("customer_age_group"),
            col("email_domain"),
            col("gender"),
            col("registration_date")
        ), "customer_id", "left") \
        .join(products_df.select(
            col("product_id"),
            col("name").alias("product_name"),
            col("category"),
            col("subcategory"),
            col("brand"),
            col("price_category"),
            col("profit_margin")
        ), "product_id", "left")
    
    # Create aggregated sales metrics
    sales_metrics_df = sales_enriched_df.groupBy(
        col("order_year"),
        col("order_month"),
        date_format(col("order_date"), "yyyy-MM-dd").alias("order_date_str"),
        col("category").alias("product_category"),
        col("customer_age_group"),
        col("order_value_category"),
        col("payment_method"),
        col("is_weekend"),
        col("gender")
    ).agg(
        # Volume Metrics
        count("order_id").alias("total_orders"),
        countDistinct("customer_id").alias("unique_customers"),
        countDistinct("product_id").alias("unique_products"),
        sum("quantity").alias("total_items_sold"),
        
        # Financial Metrics
        sum("item_total").alias("total_revenue"),
        avg("item_total").alias("avg_item_value"),
        sum("total_amount").alias("total_order_value"),
        avg("total_amount").alias("avg_order_value"),
        
        # Performance Metrics
        max("item_total").alias("max_item_value"),
        min("item_total").alias("min_item_value"),
        stddev("item_total").alias("item_value_stddev"),
        
        # Product Metrics
        avg("profit_margin").alias("avg_profit_margin"),
        sum(col("quantity") * col("unit_price") * col("profit_margin") / 100).alias("total_profit_estimate")
    ).withColumn(
        # Calculated KPIs
        "revenue_per_customer", col("total_revenue") / col("unique_customers")
    ).withColumn(
        "items_per_order", col("total_items_sold") / col("total_orders")
    ).withColumn(
        "profit_margin_percentage", 
        when(col("total_revenue") > 0, col("total_profit_estimate") / col("total_revenue") * 100)
        .otherwise(0)
    ).withColumn(
        # Performance Categorization
        "performance_tier",
        when(col("total_revenue") >= 10000, "High")
        .when(col("total_revenue") >= 5000, "Medium")
        .when(col("total_revenue") >= 1000, "Low")
        .otherwise("Minimal")
    ).withColumn(
        "processed_at", current_timestamp()
    )
    
    return sales_metrics_df

def create_daily_sales_summary(spark):
    
    orders_df = spark.read.parquet("s3a://silver/orders")
    
    daily_summary = orders_df.groupBy(
        date_format(col("order_date"), "yyyy-MM-dd").alias("sales_date"),
        col("order_year"),
        col("order_month")
    ).agg(
        count("order_id").alias("daily_orders"),
        countDistinct("customer_id").alias("daily_unique_customers"),
        sum("total_amount").alias("daily_revenue"),
        avg("total_amount").alias("daily_avg_order_value"),
        sum("items_count").alias("daily_items_sold"),
        
        # Analysis by time of day
        sum(when(col("order_hour").between(6, 11), col("total_amount")).otherwise(0)).alias("morning_revenue"),
        sum(when(col("order_hour").between(12, 17), col("total_amount")).otherwise(0)).alias("afternoon_revenue"),
        sum(when(col("order_hour").between(18, 23), col("total_amount")).otherwise(0)).alias("evening_revenue"),
        sum(when(col("order_hour").between(0, 5), col("total_amount")).otherwise(0)).alias("night_revenue"),
        
        # Analysis by value category
        sum(when(col("order_value_category") == "High", col("total_amount")).otherwise(0)).alias("high_value_revenue"),
        sum(when(col("order_value_category") == "Medium", col("total_amount")).otherwise(0)).alias("medium_value_revenue"),
        sum(when(col("order_value_category") == "Low", col("total_amount")).otherwise(0)).alias("low_value_revenue"),
        
        # Weekend vs Weekday
        sum(when(col("is_weekend"), col("total_amount")).otherwise(0)).alias("weekend_revenue"),
        sum(when(~col("is_weekend"), col("total_amount")).otherwise(0)).alias("weekday_revenue")
        
    ).withColumn(
        "customer_acquisition_rate",
        col("daily_unique_customers") / col("daily_orders") * 100
    ).withColumn(
        "processed_at", current_timestamp()
    )
    
    return daily_summary

def write_to_gold(df, table_name, mode="overwrite"):

    gold_path = f"s3a://gold/{table_name}"
    
    df.write \
        .mode(mode) \
        .partitionBy("order_year", "order_month") \
        .parquet(gold_path)

def main():

    print("Starting sales metrics processing - Gold Layer")
    
    spark = create_spark_session()
    
    try:
        print("Creating detailed sales metrics...")
        sales_metrics = create_sales_metrics_view(spark)
        
        print(f"Total metrics records: {sales_metrics.count()}")
        
        print("Saving sales metrics to Gold layer...")
        write_to_gold(sales_metrics, "sales_metrics")
        
        print("Creating daily sales summary...")
        daily_summary = create_daily_sales_summary(spark)
        
        print(f"Total days with sales: {daily_summary.count()}")
        
        print("Saving daily summary to Gold layer...")
        write_to_gold(daily_summary, "daily_sales_summary")
        
        print("\nExample generated metrics:")
        sales_metrics.select(
            "order_year", "order_month", "product_category", 
            "total_orders", "total_revenue", "avg_order_value", 
            "performance_tier"
        ).show(20, truncate=False)
        
        print("Sales metrics processing completed successfully!")
        
    except Exception as e:
        print(f"Processing error: {e}")
        import traceback
        traceback.print_exc()
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
