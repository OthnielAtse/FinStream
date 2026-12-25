import pyspark.sql.functions as F
from databricks.sdk.runtime import spark
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame

CATALOG = spark.conf.get("finstream.catalog")


@dp.table(
    name=f"{CATALOG}.gold.fraud_watchlist_alert",
    comment="Alert details where transaction has been performed with blocked card",
)
def fraud_watchlist_alert() -> DataFrame:

    transactions_df = spark.readStream.table(f"{CATALOG}.silver.transactions_streaming")
    fraud_watchlist_df = spark.readStream.table(
        f"{CATALOG}.silver.fraud_watchlist_streaming"
    )
    customers_df = spark.read.table(f"{CATALOG}.silver.customers")

    transactions_with_watermark = transactions_df.withWatermark(
        "transaction_timestamp", "5 minutes"
    )
    fraud_watchlist_with_watermark = fraud_watchlist_df.withWatermark(
        "effective_from", "5 minutes"
    )

    joined_df = (
        transactions_with_watermark.join(
            fraud_watchlist_with_watermark,
            transactions_with_watermark.card_number
            == fraud_watchlist_with_watermark.entity_id,
            "inner",
        )
        .join(customers_df, "customer_id", "left")
        .select(
            # alert
            F.concat_ws(
                "-", F.lit("ALERT"), F.col("transaction_id"), F.col("watchlist_id")
            ).alias("alert_id"),
            F.lit("FRAUD_CARD").alias("alert_type"),
            F.current_timestamp().alias("alert_timestamp"),
            # customer
            transactions_with_watermark.customer_id.alias("customer_id"),
            F.concat_ws(" ", F.col("first_name"), F.col("last_name")).alias(
                "customer_name"
            ),
            customers_df.transaction_limit.alias("transaction_limit"),
            customers_df.email.alias("customer_email"),
            # transaction
            transactions_with_watermark.transaction_id.alias("transaction_id"),
            F.concat(
                F.lit("**************"),
                F.substring(transactions_with_watermark.card_number, -4, 4),
            ).alias("card_number_masked"),
            transactions_with_watermark.amount.alias("amount"),
            transactions_with_watermark.currency,
            transactions_with_watermark.merchant_name,
            transactions_with_watermark.merchant_category,
            transactions_with_watermark.transaction_type,
            transactions_with_watermark.payment_channel,
            transactions_with_watermark.city.alias("transaction_city"),
            transactions_with_watermark.country.alias("transaction_country"),
            transactions_with_watermark.is_international,
            transactions_with_watermark.transaction_timestamp,
            transactions_with_watermark.status.alias("transaction_status"),
            # watchlist
            fraud_watchlist_with_watermark.watchlist_id,
            fraud_watchlist_with_watermark.watch_type,
            fraud_watchlist_with_watermark.risk_level,
            fraud_watchlist_with_watermark.action,
            fraud_watchlist_with_watermark.reason_description,
            fraud_watchlist_with_watermark.reported_by,
            fraud_watchlist_with_watermark.reported_source,
            fraud_watchlist_with_watermark.city.alias("watchlist_city"),
            fraud_watchlist_with_watermark.country.alias("watchlist_country"),
            fraud_watchlist_with_watermark.effective_from.alias(
                "watchlist_effective_from"
            ),
        )
    )

    return joined_df
