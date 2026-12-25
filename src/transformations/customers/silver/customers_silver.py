import pyspark.sql.functions as F
from databricks.sdk.runtime import spark
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame

CATALOG = spark.conf.get("finstream.catalog")


@dp.table(
    name=f"{CATALOG}.silver.customers",
    comment="Customers data processe to silver layer from bronze",
)
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
def customers_silver() -> DataFrame:

    bronze_customers_df = spark.readStream.table(f"{CATALOG}.bronze.customers")

    transformed_streaming_df = bronze_customers_df.select(
        F.col("customer_id"),
        F.col("first_name"),
        F.col("last_name"),
        F.col("gender"),
        F.col("age"),
        F.col("city"),
        F.col("state"),
        F.col("country"),
        F.col("annual_income"),
        F.col("customer_segment"),
        F.to_date(F.col("account_open_date"), "yyyy-MM-dd").alias("account_open_date"),
        F.col("risk_score"),
        F.col("preferred_spending_min"),
        F.col("preferred_spending_max"),
        F.col("preferred_city"),
        F.col("preferred_country"),
        F.col("trusted_device_id"),
        F.col("card_number"),
        F.col("card_type"),
        F.col("email"),
        F.col("transaction_limit"),
        F.col("update_timestamp"),
    )

    return transformed_streaming_df
