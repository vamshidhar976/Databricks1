from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Silver Layer: Cleaned and validated transaction data
# Purpose: Apply data quality rules, mask sensitive data, remove duplicates

@dp.materialized_view(
    comment="Cleaned transaction data with quality checks and masked credit card numbers"
)
@dp.expect_or_drop("valid_transaction_id", "transactionID IS NOT NULL")
@dp.expect_or_drop("valid_customer_id", "customerID IS NOT NULL")
@dp.expect_or_drop("valid_price", "totalPrice > 0 AND unitPrice > 0")
@dp.expect_or_drop("valid_quantity", "quantity > 0")
@dp.expect("valid_datetime", "dateTime IS NOT NULL")
def silver_transactions_cleaned():
    """
    Clean and validate transaction data:
    - Remove records with missing critical fields (IDs, prices, quantities)
    - Mask credit card numbers for privacy (show only last 4 digits)
    - Add derived fields (transaction date, hour)
    - Remove duplicate transactions
    """
    df = spark.read.table("bronze_transactions")
    
    return df.select(
        "transactionID",
        "customerID",
        "franchiseID",
        "dateTime",
        F.date_trunc("day", "dateTime").alias("transaction_date"),
        F.hour("dateTime").alias("transaction_hour"),
        "product",
        "quantity",
        "unitPrice",
        "totalPrice",
        "paymentMethod",
        # Mask credit card - show only last 4 digits
        F.concat(
            F.lit("****-****-****-"),
            F.substring(F.col("cardNumber").cast("string"), -4, 4)
        ).alias("cardNumber_masked")
    ).dropDuplicates(["transactionID"])
