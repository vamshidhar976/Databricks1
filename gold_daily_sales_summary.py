from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold Layer: Daily sales summary for business reporting
# Purpose: Aggregate transaction data by day for executive dashboards

@dp.materialized_view(
    comment="Daily sales summary with revenue, transaction count, and average order value",
    cluster_by=["transaction_date"]
)
def gold_daily_sales_summary():
    """
    Business-ready daily sales metrics:
    - Total revenue per day
    - Number of transactions
    - Average order value
    - Unique customers per day
    - Total items sold
    
    This table is optimized for dashboard queries and business reporting.
    """
    df = spark.read.table("silver_transactions_cleaned")
    
    return df.groupBy("transaction_date").agg(
        # Revenue metrics
        F.sum("totalPrice").alias("total_revenue"),
        F.avg("totalPrice").alias("avg_order_value"),
        
        # Volume metrics
        F.count("transactionID").alias("transaction_count"),
        F.countDistinct("customerID").alias("unique_customers"),
        F.sum("quantity").alias("total_items_sold"),
        
        # Product insights
        F.count_distinct("product").alias("unique_products_sold"),
        
        # Payment method distribution
        F.sum(F.when(F.col("paymentMethod") == "visa", 1).otherwise(0)).alias("visa_transactions"),
        F.sum(F.when(F.col("paymentMethod") == "mastercard", 1).otherwise(0)).alias("mastercard_transactions"),
        F.sum(F.when(F.col("paymentMethod") == "amex", 1).otherwise(0)).alias("amex_transactions")
    ).orderBy("transaction_date")
