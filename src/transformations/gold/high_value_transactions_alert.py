from pyspark import pipelines as dp 
from pyspark.sql.dataframe import DataFrame
import json
import pyspark.sql.functions as F
from pyspark.sql.types import * 


@dp.table(
     name = "finstream_dev.gold.high_value_transactions_alert",
     comment = "Alert details where transaction has been performed with value higher than what is configured by customer"
)
def high_value_transactions_alert() -> DataFrame:

    silver_transaction_df = spark.readStream.table("finstream_dev.silver.transactions_streaming")
    silver_customers_df = spark.read.table("finstream_dev.silver.customers")

    joined_df = (silver_transaction_df.join(silver_customers_df, silver_transaction_df.customer_id==silver_customers_df.customer_id, "left")
                                     .filter(F.col("amount") > F.col("transaction_limit"))
                                     .select(
                                         F.concat_ws("-", F.lit("ALERT"), F.col("transaction_id")).alias("alert_id"),
                                         F.lit("HIGH_VALUE_TRANSACTION").alias("alert_type"),
                                         F.current_timestamp().alias("alert_timestamp"),

                                         silver_transaction_df.transaction_id.alias("transaction_id"),
                                         silver_transaction_df.customer_id.alias("customer_id"),
                                         F.concat_ws(" ", F.col("first_name"), F.col("last_name")).alias("customer_name"),
                                         silver_transaction_df.amount.alias("transaction_amount"),
                                         silver_customers_df.transaction_limit.alias("transaction_limit"),
                                         silver_customers_df.email.alias("customer_email"),
                                         silver_transaction_df.currency,
                                         silver_transaction_df.merchant_name,
                                         silver_transaction_df.merchant_category,
                                         silver_transaction_df.transaction_type,
                                         silver_transaction_df.payment_channel,
                                         silver_transaction_df.city,
                                         silver_transaction_df.country,
                                         silver_transaction_df.is_international,
                                         silver_transaction_df.transaction_timestamp,
                                         silver_transaction_df.status
                                             
                                    )
    )
    
    return joined_df
