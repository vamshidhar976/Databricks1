from pyspark import pipelines as dp

# Bronze Layer: Raw customer data ingestion
# Purpose: Load data as-is from the source system with no transformations

@dp.materialized_view(
    comment="Raw customer data from bakehouse sales system"
)
def bronze_customers():
    """
    Load raw customer data from samples catalog.
    This is the landing zone - data is kept exactly as received.
    """
    return spark.read.table("samples.bakehouse.sales_customers")
