import pyspark.sql.functions as F
from databricks.sdk.runtime import spark
from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CATALOG = spark.conf.get("finstream.catalog")


@dp.table(
    name=f"{CATALOG}.silver.transactions_streaming",
    comment="Transaction data processe to silver layer from bronze",
)
@dp.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_card_number", "card_number IS NOT NULL")
@dp.expect_or_drop("valid_merchant_id", "merchant_id IS NOT NULL")
@dp.expect_or_drop("valid_amount", "amount > 0")
def transactions_silver() -> DataFrame:

    bronze_streaming_df = spark.readStream.table(
        f"{CATALOG}.bronze.transactions_streaming"
    )

    schema = StructType(
        [
            StructField("transaction_id", StringType()),
            StructField("customer_id", StringType()),
            StructField("card_number", StringType()),
            StructField("merchant_id", StringType()),
            StructField("merchant_name", StringType()),
            StructField("merchant_category", StringType()),
            StructField("amount", DoubleType()),
            StructField("currency", StringType()),
            StructField("transaction_type", StringType()),
            StructField("payment_channel", StringType()),
            StructField("device_id", StringType()),
            StructField("city", StringType()),
            StructField("country", StringType()),
            StructField("transaction_timestamp", TimestampType()),
            StructField("is_international", BooleanType()),
            StructField("status", StringType()),
        ]
    )

    transformed_streaming_df = bronze_streaming_df.select(
        F.from_json(F.col("value"), schema).alias("data"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("ingestion_timestamp").alias("bronze_ingestion_timestamp"),
        F.col("source").alias("ingestion_source"),
    ).select(
        F.col("data.*"),
        F.col("kafka_topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
        F.col("kafka_timestamp"),
        F.col("ingestion_source"),
        F.col("bronze_ingestion_timestamp"),
        F.current_timestamp().alias("silver_timestamp"),
    )

    return transformed_streaming_df
