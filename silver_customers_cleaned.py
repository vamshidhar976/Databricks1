from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Silver Layer: Cleaned and validated customer data
# Purpose: Standardize formats, validate data quality, prepare for analytics

@dp.materialized_view(
    comment="Cleaned customer data with standardized formats and quality checks"
)
@dp.expect_or_drop("valid_customer_id", "customerID IS NOT NULL")
@dp.expect_or_drop("valid_email", "email_address LIKE '%@%.%'")
@dp.expect("valid_name", "first_name IS NOT NULL AND last_name IS NOT NULL")
@dp.expect("valid_country", "country IS NOT NULL")
def silver_customers_cleaned():
    """
    Clean and validate customer data:
    - Remove records with invalid emails or missing customer IDs
    - Standardize name formats (proper case)
    - Create full name field for easy reference
    - Validate geographic information
    - Remove duplicate customer records
    """
    df = spark.read.table("bronze_customers")
    
    return df.select(
        "customerID",
        # Standardize names to proper case
        F.initcap("first_name").alias("first_name"),
        F.initcap("last_name").alias("last_name"),
        # Create full name for convenience
        F.concat_ws(" ", F.initcap("first_name"), F.initcap("last_name")).alias("full_name"),
        F.lower("email_address").alias("email_address"),
        "phone_number",
        "address",
        "city",
        "state",
        "country",
        "continent",
        "postal_zip_code",
        "gender"
    ).dropDuplicates(["customerID"])
