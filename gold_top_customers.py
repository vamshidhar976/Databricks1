from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Gold Layer: Top customers by lifetime value
# Purpose: Identify high-value customers for marketing and retention programs

@dp.materialized_view(
    comment="Customer lifetime value and purchase behavior analytics",
    cluster_by=["continent", "country"]
)
def gold_top_customers():
    """
    Business-ready customer analytics:
    - Customer lifetime value (total spend)
    - Purchase frequency and recency
    - Average order value per customer
    - Geographic segmentation
    
    Use this table to identify VIP customers, segment by geography,
    and drive retention/marketing campaigns.
    """
    transactions = spark.read.table("silver_transactions_cleaned")
    customers = spark.read.table("silver_customers_cleaned")
    
    # Calculate customer purchase behavior
    customer_metrics = transactions.groupBy("customerID").agg(
        F.sum("totalPrice").alias("lifetime_value"),
        F.count("transactionID").alias("purchase_count"),
        F.avg("totalPrice").alias("avg_order_value"),
        F.max("dateTime").alias("last_purchase_date"),
        F.min("dateTime").alias("first_purchase_date"),
        F.sum("quantity").alias("total_items_purchased")
    )
    
    # Join with customer details
    return customer_metrics.join(
        customers, 
        "customerID", 
        "inner"
    ).select(
        "customerID",
        "full_name",
        "email_address",
        "city",
        "state",
        "country",
        "continent",
        "gender",
        "lifetime_value",
        "purchase_count",
        "avg_order_value",
        "total_items_purchased",
        "first_purchase_date",
        "last_purchase_date",
        # Calculate days since last purchase
        F.datediff(F.current_date(), F.col("last_purchase_date")).alias("days_since_last_purchase")
    ).orderBy(F.desc("lifetime_value"))
