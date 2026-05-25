from pyspark import pipelines as dp

# Bronze Layer: Raw transaction data ingestion
# Purpose: Load data as-is from the source system with no transformations

@dp.materialized_view(
    comment="Raw transaction data from bakehouse sales system"
)
def bronze_transactions():
    """
    Load raw transaction data from samples catalog.
    This is the landing zone - data is kept exactly as received.
    """
    return spark.read.table("samples.bakehouse.sales_transactions")
